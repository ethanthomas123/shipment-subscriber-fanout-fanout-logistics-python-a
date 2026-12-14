"""Domain decision: isolate each shipment subscriber in its own queue message."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Callable


class EventKind(str, Enum):
    IN_TRANSIT = "in_transit"
    DELIVERED = "delivered"
    EXCEPTION = "exception"


@dataclass(frozen=True)
class ProofOfDelivery:
    object_key: str
    sha256: str
    signed_by: str


@dataclass(frozen=True)
class ShipmentException:
    category: str
    detail: str
    action_required: bool


@dataclass(frozen=True)
class ShipmentEvent:
    shipment_id: str
    event_id: str
    kind: EventKind
    occurred_at: datetime
    proof: ProofOfDelivery | None = None
    exception: ShipmentException | None = None

    def validate(self) -> None:
        if self.kind is EventKind.DELIVERED and self.proof is None:
            raise ValueError("delivered events require proof of delivery")
        if self.kind is EventKind.EXCEPTION and self.exception is None:
            raise ValueError("exception events require exception details")
        if self.kind is not EventKind.DELIVERED and self.proof is not None:
            raise ValueError("proof of delivery belongs only on delivered events")
        if self.kind is not EventKind.EXCEPTION and self.exception is not None:
            raise ValueError("exception details belong only on exception events")


@dataclass(frozen=True)
class Subscriber:
    subscriber_id: str
    callback_url: str


@dataclass(frozen=True)
class FanoutReceipt:
    event_id: str
    accepted: int
    delivery_ids: tuple[str, ...]


def _delivery_id(event_id: str, subscriber_id: str) -> str:
    value = f"{event_id}:{subscriber_id}".encode("utf-8")
    return hashlib.sha256(value).hexdigest()[:24]


def fan_out_event(
    event: ShipmentEvent,
    subscribers: list[Subscriber],
    publish: Callable[[dict[str, object], str], dict[str, object]],
) -> FanoutReceipt:
    """Publish one independently retryable message per unique subscriber."""
    event.validate()
    unique_subscribers = {item.subscriber_id: item for item in subscribers}
    delivery_ids: list[str] = []

    for subscriber_id in sorted(unique_subscribers):
        subscriber = unique_subscribers[subscriber_id]
        delivery_id = _delivery_id(event.event_id, subscriber.subscriber_id)
        payload: dict[str, object] = {
            "delivery_id": delivery_id,
            "subscriber_id": subscriber.subscriber_id,
            "callback_url": subscriber.callback_url,
            "shipment": {
                "shipment_id": event.shipment_id,
                "event_id": event.event_id,
                "kind": event.kind.value,
                "occurred_at": event.occurred_at.isoformat(),
            },
        }
        if event.proof:
            payload["proof_of_delivery"] = {
                "object_key": event.proof.object_key,
                "sha256": event.proof.sha256,
                "signed_by": event.proof.signed_by,
            }
        if event.exception:
            payload["exception"] = {
                "category": event.exception.category,
                "detail": event.exception.detail,
                "action_required": event.exception.action_required,
            }

        publish(payload, delivery_id)
        delivery_ids.append(delivery_id)

    return FanoutReceipt(
        event_id=event.event_id,
        accepted=len(delivery_ids),
        delivery_ids=tuple(delivery_ids),
    )
