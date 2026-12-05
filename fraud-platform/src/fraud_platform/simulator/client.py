"""HTTP ingestion client for the transaction simulator.

Behaves like an external banking application: talks to FastAPI over
real HTTP with the X-API-Key header. Retries with exponential backoff
on connection errors and 5xx responses; 4xx responses (validation,
auth) fail fast — retrying them would be pointless. Never retries a
request whose response was received.
"""

from __future__ import annotations

import time
from dataclasses import dataclass

import httpx


@dataclass(frozen=True)
class SendResult:
    status_code: int  # 0 = transport failure after retries
    duplicate: bool
    error: str | None
    attempts: int

    @property
    def created(self) -> bool:
        return self.status_code == 201


class IngestClient:
    def __init__(
        self,
        base_url: str,
        api_key: str,
        *,
        timeout: float = 10.0,
        max_retries: int = 3,
        backoff_base: float = 0.2,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self._max_retries = max_retries
        self._backoff_base = backoff_base
        self._http = httpx.Client(
            base_url=base_url.rstrip("/"),
            timeout=timeout,
            headers={"X-API-Key": api_key},
            transport=transport,
        )

    def close(self) -> None:
        self._http.close()

    def send(self, payload: dict) -> SendResult:
        attempts = 0
        last_error: str | None = None
        while True:
            attempts += 1
            try:
                response = self._http.post("/v1/transactions", json=payload)
            except httpx.HTTPError as exc:
                last_error = type(exc).__name__
                if attempts <= self._max_retries:
                    time.sleep(self._backoff_base * (2 ** (attempts - 1)))
                    continue
                return SendResult(0, False, last_error, attempts)

            if response.status_code >= 500 and attempts <= self._max_retries:
                time.sleep(self._backoff_base * (2 ** (attempts - 1)))
                continue

            duplicate = False
            if response.status_code == 200:
                try:
                    duplicate = bool(response.json().get("duplicate"))
                except ValueError:
                    duplicate = False
            error = None
            if response.status_code >= 400:
                error = f"http_{response.status_code}"
            return SendResult(response.status_code, duplicate, error, attempts)
