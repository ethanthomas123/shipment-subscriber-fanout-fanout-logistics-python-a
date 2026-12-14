from datetime import datetime, timezone

import pytest

from notification_fanout import (
    EventKind,
    ProofOfDelivery,
    ShipmentEvent,
    Subscriber,
    fan_out_event,
)


class RecordingPublisher:
    def __init__(self) -> None:
        self.calls: list[tuple[dict[str, object], str]] = []

    def publish(self, payload: dict[str, object], idempotency_key: str) -> dict[str, object]:
        self.calls.append((payload, idempotency_key))
        return {"message_id": f"message-{len(self.calls)}"}


def test_delivered_event_becomes_one_message_per_unique_subscriber() -> None:
    event = ShipmentEvent(
        shipment_id="SHP-2048",
        event_id="evt-delivered-7",
        kind=EventKind.DELIVERED,
        occurred_at=datetime(2026, 9, 18, 8, 30, tzinfo=timezone.utc),
        proof=ProofOfDelivery(
            object_key="pod/SHP-2048.pdf",
            sha256="a" * 64,
            signed_by="M. Chen",
        ),
    )
    subscribers = [
        Subscriber("merchant", "https://merchant.example/events"),
        Subscriber("customer", "https://customer.example/events"),
        Subscriber("merchant", "https://merchant.example/events"),
    ]
    publisher = RecordingPublisher()

    receipt = fan_out_event(event, subscribers, publisher.publish)

    assert receipt.accepted == 2
    assert len(set(receipt.delivery_ids)) == 2
    assert [call[0]["subscriber_id"] for call in publisher.calls] == ["customer", "merchant"]
    assert all(call[0]["proof_of_delivery"] == {
        "object_key": "pod/SHP-2048.pdf",
        "sha256": "a" * 64,
        "signed_by": "M. Chen",
    } for call in publisher.calls)
    assert [call[1] for call in publisher.calls] == list(receipt.delivery_ids)


def test_delivery_without_proof_is_rejected_before_publish() -> None:
    event = ShipmentEvent(
        shipment_id="SHP-2048",
        event_id="evt-delivered-8",
        kind=EventKind.DELIVERED,
        occurred_at=datetime(2026, 9, 18, tzinfo=timezone.utc),
    )
    publisher = RecordingPublisher()

    with pytest.raises(ValueError, match="require proof"):
        fan_out_event(
            event,
            [Subscriber("merchant", "https://merchant.example/events")],
            publisher.publish,
        )

    assert publisher.calls == []
