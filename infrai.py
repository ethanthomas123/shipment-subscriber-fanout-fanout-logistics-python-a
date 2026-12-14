"""Small, explicit Infrai queue client used by the logistics example."""

from __future__ import annotations

import os
import time
from dataclasses import dataclass
from typing import Any, Callable

import requests


BASE_URL = "https://api.infrai.cc"


@dataclass(frozen=True)
class InfraiError(Exception):
    code: str
    details: dict[str, Any]
    status_code: int

    def __str__(self) -> str:
        return f"{self.code}: {self.details}"


class QueueClient:
    def __init__(
        self,
        api_key: str,
        session: requests.Session | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._api_key = api_key
        self._session = session or requests.Session()
        self._sleep = sleep

    def publish(self, payload: dict[str, Any], idempotency_key: str) -> dict[str, Any]:
        delay = 1.0
        for attempt in range(4):
            response = self._session.request(
                method="POST",
                url=f"{BASE_URL}/v1/queue/publish",
                json={"queue": os.environ["INFRAI_QUEUE"], "payload": payload},
                headers={
                    "Authorization": f"Bearer {self._api_key}",
                    "Idempotency-Key": idempotency_key,
                },
                timeout=30,
            )
            try:
                envelope = response.json()
            except ValueError:
                response.raise_for_status()
                raise RuntimeError("Infrai returned a response that was not JSON")

            if not envelope.get("ok"):
                error = envelope.get("error") or {}
                if response.status_code == 429 and attempt < 3:
                    retry_after = response.headers.get("Retry-After")
                    self._sleep(float(retry_after) if retry_after else delay)
                    delay *= 2
                    continue
                raise InfraiError(
                    code=str(error.get("code") or response.status_code),
                    details=error,
                    status_code=response.status_code,
                )

            if response.status_code >= 500:
                response.raise_for_status()
            return envelope.get("data") or {}

        raise RuntimeError("retry loop ended unexpectedly")


class Infrai:
    def __init__(self, api_key: str | None = None) -> None:
        self.queue = QueueClient(api_key or os.environ["INFRAI_API_KEY"])


infrai = Infrai()
