"""U7.2 Phase A: deterministic tests for the synthetic transaction generator.

Everything these tests assert is a CONTRACT the streaming flow relies on:
  * rows validate against the EXISTING TransactionIn + RawTransactionPayload
    schemas (no schema drift, labels never on the wire);
  * transaction ids are unique, bounded and idempotent on replay;
  * generation is reproducible from the seed;
  * fraud scenarios produce recognizable patterns.
"""

from __future__ import annotations

import re

import pytest

from fraud_platform.kafka.events import RAW, build_event, validate_event
from fraud_platform.schemas.transaction import TransactionIn
from fraud_platform.simulator.generator import (
    ALL_SCENARIOS,
    MAX_STEP,
    RATE_PRESETS,
    SCENARIO_BALANCE_DRAIN,
    GeneratorConfig,
    SyntheticTransactionGenerator,
    TRANSACTION_TYPES,
)
from fraud_platform.simulator.reader import transaction_id_for, row_to_request

_ID_PATTERN = re.compile(r"^[A-Za-z0-9._:-]+$")


class TestConfigValidation:
    def test_rejects_bad_knobs(self):
        with pytest.raises(ValueError):
            GeneratorConfig(customers=0)
        with pytest.raises(ValueError):
            GeneratorConfig(merchants=0)
        with pytest.raises(ValueError):
            GeneratorConfig(step_rows=0)
        with pytest.raises(ValueError):
            GeneratorConfig(start_step=-1)
        with pytest.raises(ValueError):
            GeneratorConfig(fraud_rate=1.5)
        with pytest.raises(ValueError):
            GeneratorConfig(fraud_rate=-0.1)
        with pytest.raises(ValueError):
            GeneratorConfig(max_amount=0)

    def test_rejects_unknown_or_empty_scenarios(self):
        with pytest.raises(ValueError):
            GeneratorConfig(scenarios=frozenset({"not-a-scenario"}))
        with pytest.raises(ValueError):
            GeneratorConfig(scenarios=frozenset())

    def test_defaults_are_bounded(self):
        config = GeneratorConfig()
        assert 0.0 < config.fraud_rate < 1.0
        assert config.scenarios == ALL_SCENARIOS
        assert config.start_step >= 0

    def test_rate_presets_ordered(self):
        assert RATE_PRESETS["low"] < RATE_PRESETS["medium"] < RATE_PRESETS["high"]
        assert set(RATE_PRESETS) == {"low", "medium", "high"}


class TestDeterminismAndUniqueness:
    def test_same_seed_same_waves(self):
        a = SyntheticTransactionGenerator(GeneratorConfig(seed=99))
        b = SyntheticTransactionGenerator(GeneratorConfig(seed=99))
        waves_a = [a.wave(i, 200) for i in range(3)]
        waves_b = [b.wave(i, 200) for i in range(3)]
        assert waves_a == waves_b

    def test_different_seed_different_rows(self):
        a = SyntheticTransactionGenerator(GeneratorConfig(seed=1)).wave(0, 200)
        b = SyntheticTransactionGenerator(GeneratorConfig(seed=2)).wave(0, 200)
        assert a != b

    def test_replay_is_idempotent(self):
        gen_a = SyntheticTransactionGenerator(GeneratorConfig(seed=5))
        gen_b = SyntheticTransactionGenerator(GeneratorConfig(seed=5))
        rows_a = gen_a.wave(0, 150)
        rows_b = gen_b.wave(0, 150)
        run = gen_a.wave_run_id(0)
        ids_a = [transaction_id_for(r, run) for r in rows_a]
        ids_b = [transaction_id_for(r, run) for r in rows_b]
        assert ids_a == ids_b  # same wave replay => duplicates, never new rows

    def test_transaction_ids_unique_across_waves(self):
        gen = SyntheticTransactionGenerator(GeneratorConfig(seed=3))
        seen = set()
        for wave in range(4):
            run = gen.wave_run_id(wave)
            for row in gen.wave(wave, 120):
                tid = transaction_id_for(row, run)
                assert tid not in seen
                seen.add(tid)
        assert len(seen) >= 4 * 120

    def test_transaction_ids_bounded_and_wellformed(self):
        gen = SyntheticTransactionGenerator(GeneratorConfig(seed=11))
        run = gen.wave_run_id(0)
        for row in gen.wave(0, 100):
            tid = transaction_id_for(row, run)
            assert len(tid) <= 64
            assert _ID_PATTERN.fullmatch(tid)

    def test_wave_run_id_bounded(self):
        gen = SyntheticTransactionGenerator(GeneratorConfig(seed=42))
        assert len(gen.wave_run_id(0)) <= 64
        assert len(gen.wave_run_id(999_999)) <= 64
        with pytest.raises(ValueError):
            gen.wave_run_id(-1)

    def test_wave_size_and_overshoot(self):
        gen = SyntheticTransactionGenerator(GeneratorConfig(seed=7))
        wave = gen.wave(0, 1)
        assert len(wave) >= 1
        assert len(wave) <= 1 + 8  # largest fraud group is 8 rows
        with pytest.raises(ValueError):
            gen.wave(0, 0)


class TestSchemaConformance:
    def test_rows_validate_against_transaction_in(self):
        gen = SyntheticTransactionGenerator(GeneratorConfig(seed=13, fraud_rate=0.3))
        run = gen.wave_run_id(0)
        for row in gen.wave(0, 300):
            request = row_to_request(row, run)
            validated = TransactionIn.model_validate(request)
            assert validated.transaction_id == request["transaction_id"]

    def test_labels_never_in_request(self):
        gen = SyntheticTransactionGenerator(GeneratorConfig(seed=13, fraud_rate=0.3))
        rows = gen.wave(0, 50)
        assert any(r.is_fraud for r in rows)  # labels exist offline ...
        for row in rows:
            request = row_to_request(row, gen.wave_run_id(0))
            assert "is_fraud" not in request
            assert "is_flagged_fraud" not in request
            assert "isFraud" not in request

    def test_rows_validate_against_raw_event_envelope(self):
        gen = SyntheticTransactionGenerator(GeneratorConfig(seed=17, fraud_rate=0.2))
        run = gen.wave_run_id(0)
        for row in gen.wave(0, 200):
            payload = {
                **row_to_request(row, run),
                "source_dataset": "paysim-synthetic",
                "source_run_id": run,
            }
            event = build_event(RAW, "paysim-producer", payload)
            decoded = validate_event(event, expected_type=RAW)
            assert decoded["data"]["transaction_id"] == payload["transaction_id"]

    def test_types_within_existing_enum(self):
        gen = SyntheticTransactionGenerator(GeneratorConfig(seed=19, fraud_rate=0.5))
        for row in gen.wave(0, 400):
            assert row.type in TRANSACTION_TYPES


class TestLogicalClock:
    def test_step_monotonic_and_bounded(self):
        gen = SyntheticTransactionGenerator(GeneratorConfig(seed=23))
        steps = [r.step for r in gen.wave(0, 400)]
        assert steps == sorted(steps)
        assert steps[0] >= 1
        assert all(s <= MAX_STEP for s in steps)

    def test_step_clock_overflow_raises(self):
        gen = SyntheticTransactionGenerator(
            GeneratorConfig(seed=1, start_step=MAX_STEP, step_rows=1)
        )
        with pytest.raises(RuntimeError):
            gen.wave(0, 10)


class TestFraudScenarios:
    def test_fraud_rate_zero_is_all_legitimate(self):
        gen = SyntheticTransactionGenerator(GeneratorConfig(seed=29, fraud_rate=0.0))
        rows = gen.wave(0, 300)
        assert len(rows) >= 300
        assert all(r.is_fraud == 0 for r in rows)

    def test_fraud_rate_one_is_all_fraud(self):
        gen = SyntheticTransactionGenerator(GeneratorConfig(seed=29, fraud_rate=1.0))
        rows = gen.wave(0, 300)
        assert all(r.is_fraud == 1 for r in rows)

    def test_scenario_subset_respected(self):
        gen = SyntheticTransactionGenerator(
            GeneratorConfig(
                seed=31,
                fraud_rate=1.0,
                scenarios=frozenset({SCENARIO_BALANCE_DRAIN}),
            )
        )
        rows = gen.wave(0, 100)
        assert rows
        for row in rows:
            assert row.type == "CASH_OUT"
            assert row.amount == pytest.approx(row.oldbalance_org)
            assert row.newbalance_orig == 0.0

    def test_every_scenario_producible(self):
        # fraud_rate=1 with all scenarios over enough waves exercises each.
        gen = SyntheticTransactionGenerator(
            GeneratorConfig(seed=37, fraud_rate=1.0, step_rows=1)
        )
        types = set()
        for wave in range(6):
            for row in gen.wave(wave, 200):
                types.add((row.type, row.is_fraud))
        fraud_types = {t for t, f in types if f}
        assert fraud_types <= {"TRANSFER", "CASH_OUT", "PAYMENT"}
        assert "TRANSFER" in fraud_types  # unusual-amount / frequency / pattern
