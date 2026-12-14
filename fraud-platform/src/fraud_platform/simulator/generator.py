"""Synthetic PaySim-shaped transaction generator (U7.2 Phase A).

Extension of the existing PaySim transaction architecture: instead of
REPLAYING historical CSV rows, this module GENERATES realistic synthetic
banking transactions with the exact same 7-field contract
(``simulator.reader.PaySimRow``) so they flow through the UNCHANGED
``KafkaTransactionProducer`` -> fraud.transactions.raw -> the existing
consumer/pipeline. No schema fields are added and no existing component
is modified.

Contract mapping (the 7-field PaySim contract has no location or
payment-method fields — they are expressed through it, not beyond it):
  * customer / merchant identities -> nameOrig / nameDest, using the
    PaySim conventions (``C123456`` customers, ``M0042`` merchants);
  * payment method                -> the existing ``type`` enum
    (PAYMENT, TRANSFER, CASH_OUT, CASH_IN, DEBIT);
  * timestamp                     -> ``step`` (1 step = 1 PaySim hour,
    as in the historical dataset).

Determinism / uniqueness:
  * Every wave is a pure function of (config, wave index, size) via a
    per-wave ``random.Random(seed|wave)`` — the same seed reproduces the
    exact same rows; generators are reproducible by construction.
  * ``step`` advances monotonically with every emitted row and each wave
    publishes under its own run id (``SYNTH-<seed>-w<number>``), so the
    EXISTING deterministic ``transaction_id_for`` yields globally unique
    ids and replays of the same wave are idempotent duplicates.

Fraud scenarios (configurable; each is a recognizable pattern the
platform's model/decision layer can be exercised against):
  * unusual-amount        — amount is a large share of the origin balance
  * abnormal-frequency   — one customer transacts in a rapid burst
  * unusual-merchant      — one merchant sees many distinct payers at once
  * suspicious-pattern    — TRANSFER of ~full balance, then CASH_OUT of
                            ~the same amount by the receiving account
  * balance-drain        — amount equals the origin balance exactly

Ground-truth labels (is_fraud / is_flagged_fraud) stay on the PaySimRow
for offline analysis and are NEVER sent to the API or the Kafka stream
(row_to_request strips them by design).
"""

from __future__ import annotations

import random
from dataclasses import dataclass

from .reader import PaySimRow

#: Mirrors schemas/transaction.py VALID_TRANSACTION_TYPES (defensive only).
TRANSACTION_TYPES = ("PAYMENT", "TRANSFER", "CASH_OUT", "CASH_IN", "DEBIT")
_TYPE_WEIGHTS = (0.35, 0.25, 0.20, 0.10, 0.10)

#: Types where the origin balance decreases (destination may receive).
_OUTFLOW = frozenset({"PAYMENT", "TRANSFER", "CASH_OUT", "DEBIT"})
#: Types where the destination balance increases.
_DEST_INFLOW = frozenset({"PAYMENT", "TRANSFER", "CASH_OUT"})
#: Types where the destination balance decreases (origin receives).
_DEST_OUTFLOW = frozenset({"CASH_IN"})

SCENARIO_UNUSUAL_AMOUNT = "unusual-amount"
SCENARIO_ABNORMAL_FREQUENCY = "abnormal-frequency"
SCENARIO_UNUSUAL_MERCHANT = "unusual-merchant"
SCENARIO_SUSPICIOUS_PATTERN = "suspicious-pattern"
SCENARIO_BALANCE_DRAIN = "balance-drain"

#: Bounded scenario domain (config selects a subset; never free text).
ALL_SCENARIOS = frozenset(
    {
        SCENARIO_UNUSUAL_AMOUNT,
        SCENARIO_ABNORMAL_FREQUENCY,
        SCENARIO_UNUSUAL_MERCHANT,
        SCENARIO_SUSPICIOUS_PATTERN,
        SCENARIO_BALANCE_DRAIN,
    }
)

#: Throughput presets (transactions/second) for the producer entrypoint.
RATE_PRESETS = {"low": 5.0, "medium": 25.0, "high": 100.0}

#: schemas/transaction.py upper bound for step (defensive; the logical
#: clock raises before ever exceeding it).
MAX_STEP = 1_000_000

#: PaySim's isFlaggedFraud threshold (amounts above it are flagged).
_FLAGGED_FRAUD_AMOUNT = 200_000.0


@dataclass(frozen=True)
class GeneratorConfig:
    """Bounded, validated knobs for the synthetic generator."""

    seed: int = 42
    customers: int = 500
    merchants: int = 40
    #: Rows per logical PaySim hour (step). step advances every `step_rows`
    #: emitted rows, so a 100-tps stream covers ~3600 rows/hour naturally.
    step_rows: int = 100
    start_step: int = 1
    #: Target share of fraud-pattern rows (0 = none, 1 = all). Realistic
    #: fraud prevalence in PaySim is ~0.13%; demos use higher rates.
    fraud_rate: float = 0.05
    scenarios: frozenset[str] = ALL_SCENARIOS
    max_amount: float = 250_000.0
    wave_run_prefix: str = "SYNTH"

    def __post_init__(self) -> None:
        if self.customers <= 0:
            raise ValueError("customers must be positive")
        if self.merchants <= 0:
            raise ValueError("merchants must be positive")
        if self.step_rows <= 0:
            raise ValueError("step_rows must be positive")
        if self.start_step < 0:
            raise ValueError("start_step must be >= 0")
        if not 0.0 <= self.fraud_rate <= 1.0:
            raise ValueError("fraud_rate must be within 0..1")
        unknown = self.scenarios - ALL_SCENARIOS
        if unknown:
            raise ValueError(f"unknown scenarios: {sorted(unknown)}")
        if not self.scenarios:
            raise ValueError("scenarios must not be empty")
        if self.max_amount <= 0:
            raise ValueError("max_amount must be positive")


class SyntheticTransactionGenerator:
    """Deterministic synthetic PaySim row generator.

    Rows are produced in WAVES (bounded, restartable batches) so the
    existing KafkaTransactionProducer can be reused unchanged: each wave
    is one producer run under its own run id with its own resume cursor.
    A wave may slightly overshoot `size` (fraud groups emit atomically:
    a burst is never cut in half, so the pattern stays recognizable).

    Determinism holds for a fixed call sequence: a fresh instance with
    the same config emitting the same wave sequence yields the same rows
    (the logical step clock is instance state; per-wave randomness is a
    pure function of (seed, wave index)).
    """

    def __init__(self, config: GeneratorConfig | None = None) -> None:
        self._config = config or GeneratorConfig()
        self._row_count = 0  # monotonic row clock -> step

    @property
    def config(self) -> GeneratorConfig:
        return self._config

    @property
    def emitted_rows(self) -> int:
        return self._row_count

    def wave_run_id(self, wave_index: int) -> str:
        """Run id for one wave (transaction_id prefix; <= 64 chars)."""
        if wave_index < 0:
            raise ValueError("wave_index must be >= 0")
        return f"{self._config.wave_run_prefix}-{self._config.seed}-w{wave_index:06d}"

    def wave(self, wave_index: int, size: int = 500) -> list[PaySimRow]:
        """Emit the next wave of synthetic rows (len >= size).

        The same (config, wave_index, size) on equally-positioned instances
        produces identical rows. Fraud groups emit whole, so the last group
        may overshoot `size` by a few rows.
        """
        if size <= 0:
            raise ValueError("size must be positive")
        rng = random.Random(f"{self._config.seed}|{wave_index}")
        rows: list[PaySimRow] = []
        while len(rows) < size:
            if self._fraud_due(rng):
                rows.extend(self._fraud_group(rng))
            else:
                rows.append(self._legit_row(rng))
        return rows

    # --- logical clock -------------------------------------------------

    def _next_step(self) -> int:
        step = self._config.start_step + self._row_count // self._config.step_rows
        if step > MAX_STEP:
            raise RuntimeError(
                "logical step clock exhausted (MAX_STEP reached); "
                "raise start_step boundaries by increasing step_rows"
            )
        self._row_count += 1
        return step

    # --- identities / amounts ------------------------------------------

    def _customer(self, rng: random.Random) -> str:
        return f"C{rng.randrange(self._config.customers):06d}"

    def _merchant(self, rng: random.Random) -> str:
        return f"M{rng.randrange(self._config.merchants):04d}"

    def _amount(self, rng: random.Random, *, cap: float | None = None) -> float:
        # Log-normal-ish amounts (median ~ $48, tail into the thousands).
        amount = round(2.0 ** rng.gauss(5.6, 1.1), 2)
        return min(max(amount, 0.01), cap or self._config.max_amount)

    def _fraud_due(self, rng: random.Random) -> bool:
        return rng.random() < self._config.fraud_rate

    # --- legitimate traffic ---------------------------------------------

    def _legit_row(self, rng: random.Random) -> PaySimRow:
        type_ = rng.choices(TRANSACTION_TYPES, weights=_TYPE_WEIGHTS, k=1)[0]
        step = self._next_step()
        amount = self._amount(rng)
        old_org = round(amount * rng.uniform(1.2, 25.0), 2)
        new_org = round(old_org - amount, 2) if type_ in _OUTFLOW else old_org
        old_dest = round(rng.uniform(0.0, 5000.0), 2)
        if type_ in _DEST_INFLOW:
            new_dest = round(old_dest + amount, 2)
        elif type_ in _DEST_OUTFLOW:
            new_dest = round(old_dest - amount, 2)
        else:
            new_dest = old_dest
        return PaySimRow(
            step=step,
            type=type_,
            amount=amount,
            name_orig=self._customer(rng),
            oldbalance_org=old_org,
            newbalance_orig=max(new_org, 0.0),
            name_dest=(
                self._merchant(rng) if type_ == "PAYMENT" else self._customer(rng)
            ),
            oldbalance_dest=old_dest,
            newbalance_dest=max(new_dest, 0.0),
        )

    # --- fraud scenarios -------------------------------------------------

    def _fraud_group(self, rng: random.Random) -> list[PaySimRow]:
        """One fraud scenario's row group (emitted atomically)."""
        scenario = rng.choice(sorted(self._config.scenarios))
        if scenario == SCENARIO_UNUSUAL_AMOUNT:
            return [self._unusual_amount(rng)]
        if scenario == SCENARIO_ABNORMAL_FREQUENCY:
            return self._abnormal_frequency(rng)
        if scenario == SCENARIO_UNUSUAL_MERCHANT:
            return self._unusual_merchant(rng)
        if scenario == SCENARIO_SUSPICIOUS_PATTERN:
            return self._suspicious_pattern(rng)
        return [self._balance_drain(rng)]

    def _flagged(self, amount: float) -> int:
        return 1 if amount > _FLAGGED_FRAUD_AMOUNT else 0

    def _unusual_amount(self, rng: random.Random) -> PaySimRow:
        """Amount is an unusually large share of the origin balance."""
        step = self._next_step()
        amount = round(self._amount(rng, cap=self._config.max_amount) * 8.0, 2)
        amount = min(amount, self._config.max_amount)
        old_org = round(amount / rng.uniform(0.85, 0.98), 2)
        return PaySimRow(
            step=step,
            type="TRANSFER",
            amount=amount,
            name_orig=self._customer(rng),
            oldbalance_org=old_org,
            newbalance_orig=round(old_org - amount, 2),
            name_dest=self._customer(rng),
            oldbalance_dest=round(rng.uniform(0.0, 5000.0), 2),
            newbalance_dest=round(rng.uniform(0.0, 5000.0), 2),
            is_fraud=1,
            is_flagged_fraud=self._flagged(amount),
        )

    def _abnormal_frequency(self, rng: random.Random) -> list[PaySimRow]:
        """One customer sends a rapid burst of transfers (same window)."""
        customer = self._customer(rng)
        dest = self._customer(rng)
        rows: list[PaySimRow] = []
        for _ in range(rng.randint(3, 6)):
            step = self._next_step()
            amount = self._amount(rng, cap=2000.0)
            old_org = round(amount * rng.uniform(1.05, 3.0), 2)
            rows.append(
                PaySimRow(
                    step=step,
                    type="TRANSFER",
                    amount=amount,
                    name_orig=customer,
                    oldbalance_org=old_org,
                    newbalance_orig=round(old_org - amount, 2),
                    name_dest=dest,
                    oldbalance_dest=round(rng.uniform(0.0, 5000.0), 2),
                    newbalance_dest=round(rng.uniform(0.0, 5000.0), 2),
                    is_fraud=1,
                )
            )
        return rows

    def _unusual_merchant(self, rng: random.Random) -> list[PaySimRow]:
        """One merchant receives payments from many distinct payers at once."""
        merchant = self._merchant(rng)
        rows: list[PaySimRow] = []
        for _ in range(rng.randint(4, 8)):
            step = self._next_step()
            amount = self._amount(rng, cap=5000.0)
            old_org = round(amount * rng.uniform(1.2, 10.0), 2)
            old_dest = round(rng.uniform(0.0, 20000.0), 2)
            rows.append(
                PaySimRow(
                    step=step,
                    type="PAYMENT",
                    amount=amount,
                    name_orig=self._customer(rng),
                    oldbalance_org=old_org,
                    newbalance_orig=round(old_org - amount, 2),
                    name_dest=merchant,
                    oldbalance_dest=old_dest,
                    newbalance_dest=round(old_dest + amount, 2),
                    is_fraud=1,
                )
            )
        return rows

    def _suspicious_pattern(self, rng: random.Random) -> list[PaySimRow]:
        """TRANSFER of ~full balance, then CASH_OUT of ~the same amount
        by the receiving account (the classic PaySim fraud signature)."""
        origin = self._customer(rng)
        mule = self._customer(rng)
        amount = round(self._amount(rng, cap=self._config.max_amount * 0.6), 2)
        old_org = round(amount * rng.uniform(1.0, 1.05), 2)
        mule_balance = round(rng.uniform(0.0, 1000.0), 2)
        rows = [
            PaySimRow(
                step=self._next_step(),
                type="TRANSFER",
                amount=amount,
                name_orig=origin,
                oldbalance_org=old_org,
                newbalance_orig=round(old_org - amount, 2),
                name_dest=mule,
                oldbalance_dest=mule_balance,
                newbalance_dest=round(mule_balance + amount, 2),
                is_fraud=1,
            ),
            PaySimRow(
                step=self._next_step(),
                type="CASH_OUT",
                amount=round(amount * 0.97, 2),
                name_orig=mule,
                oldbalance_org=round(mule_balance + amount, 2),
                newbalance_orig=round(mule_balance + amount * 0.03, 2),
                name_dest=self._merchant(rng),
                oldbalance_dest=round(rng.uniform(0.0, 10000.0), 2),
                newbalance_dest=round(rng.uniform(0.0, 10000.0), 2),
                is_fraud=1,
            ),
        ]
        return rows

    def _balance_drain(self, rng: random.Random) -> PaySimRow:
        """Amount equals the origin balance exactly (full drain)."""
        step = self._next_step()
        old_org = round(self._amount(rng, cap=self._config.max_amount), 2)
        return PaySimRow(
            step=step,
            type="CASH_OUT",
            amount=old_org,
            name_orig=self._customer(rng),
            oldbalance_org=old_org,
            newbalance_orig=0.0,
            name_dest=self._customer(rng),
            oldbalance_dest=round(rng.uniform(0.0, 5000.0), 2),
            newbalance_dest=round(rng.uniform(0.0, 5000.0), 2),
            is_fraud=1,
        )
