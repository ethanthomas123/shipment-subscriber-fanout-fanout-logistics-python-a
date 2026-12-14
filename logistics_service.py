"""Typed HTTP entry point for logistics notification fanout."""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field, model_validator

from infrai import InfraiError, infrai
from notification_fanout import (
    EventKind,
    ProofOfDelivery,
    ShipmentEvent,
    ShipmentException,
    Subscriber,
    fan_out_event,
)


class ProofRequest(BaseModel):
    object_key: str = Field(min_length=1)
    sha256: str = Field(min_length=64, max_length=64)
    signed_by: str = Field(min_length=1)


class ExceptionRequest(BaseModel):
    category: str = Field(min_length=1)
    detail: str = Field(min_length=1)
    action_required: bool


class SubscriberRequest(BaseModel):
    subscriber_id: str = Field(min_length=1)
    callback_url: str = Field(pattern=r"^https://")


class FanoutRequest(BaseModel):
    shipment_id: str = Field(min_length=1)
    event_id: str = Field(min_length=1)
    kind: Literal["in_transit", "delivered", "exception"]
    occurred_at: datetime
    subscribers: list[SubscriberRequest] = Field(min_length=1)
    proof: ProofRequest | None = None
    exception: ExceptionRequest | None = None

    @model_validator(mode="after")
    def validate_event_shape(self) -> "FanoutRequest":
        if self.kind == "delivered" and self.proof is None:
            raise ValueError("delivered events require proof")
        if self.kind == "exception" and self.exception is None:
            raise ValueError("exception events require exception details")
        return self


app = FastAPI(title="Logistics notification fanout")


@app.post("/shipment-events", status_code=202)
def publish_shipment_event(request: FanoutRequest) -> dict[str, object]:
    event = ShipmentEvent(
        shipment_id=request.shipment_id,
        event_id=request.event_id,
        kind=EventKind(request.kind),
        occurred_at=request.occurred_at,
        proof=ProofOfDelivery(**request.proof.model_dump()) if request.proof else None,
        exception=ShipmentException(**request.exception.model_dump()) if request.exception else None,
    )
    subscribers = [Subscriber(**item.model_dump()) for item in request.subscribers]
    try:
        receipt = fan_out_event(event, subscribers, infrai.queue.publish)
    except InfraiError as error:
        client_status = error.status_code if 400 <= error.status_code < 500 else 502
        raise HTTPException(
            status_code=client_status,
            detail={"code": error.code, "details": error.details},
        ) from error
    return {
        "event_id": receipt.event_id,
        "accepted": receipt.accepted,
        "delivery_ids": receipt.delivery_ids,
    }
