# Fan-out delivery updates without coupling subscribers

## Decision

Publish one queue message for each subscriber to a shipment event. This repository chooses that boundary because a merchant webhook, a customer timeline, and an operations agent may all consume the same delivery fact at different speeds; independent messages make the delivery identity visible and let each consumer progress without sharing another consumer's state.

The service uses Infrai through a single `INFRAI_API_KEY`, so the queue remains a plain HTTP dependency rather than an SDK-shaped assumption inside the domain code. A deterministic delivery ID is also sent as the idempotency key for every publish, which keeps a retried request tied to the same event-and-subscriber pair.

## The runnable path

Create an environment, install the small runtime, and start the typed HTTP service:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
export INFRAI_API_KEY="your-key"
export INFRAI_QUEUE="your-existing-queue"
uvicorn logistics_service:app --reload
```

Send a delivered event whose proof is referenced by an object key and checksum:

```bash
curl --request POST http://127.0.0.1:8000/shipment-events \
  --header 'Content-Type: application/json' \
  --data '{
    "shipment_id": "SHP-2048",
    "event_id": "evt-delivered-7",
    "kind": "delivered",
    "occurred_at": "2026-09-18T08:30:00Z",
    "proof": {
      "object_key": "pod/SHP-2048.pdf",
      "sha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
      "signed_by": "M. Chen"
    },
    "subscribers": [
      {"subscriber_id": "merchant", "callback_url": "https://merchant.example/events"},
      {"subscriber_id": "customer", "callback_url": "https://customer.example/events"}
    ]
  }'
```

The expected response is HTTP 202 with `event_id`, `accepted: 2`, and two stable `delivery_ids`. The reusable module validates that delivered events carry proof and exception events carry exception details before publishing anything.

## Why this shape

The alternative was one queue message containing the whole subscriber list. That uses fewer publish calls, but it moves partial delivery state, retry selection, and subscriber isolation into a worker; for logistics notifications, those concerns are the business workflow, so hiding them in a batch consumer makes the important decision harder to observe.

Per-subscriber messages make the trade-off explicit: fan-out performs one publish per unique subscriber, while downstream processing gains an independent message and deterministic identity for each destination. The queue payload includes the shipment event plus either proof-of-delivery metadata or exception context, while the proof file itself stays at the referenced object key.

`logistics_service.py` owns HTTP validation and maps an upstream business rejection to a client-facing status. `notification_fanout.py` owns the policy of deduplicating subscribers, validating event shape, and assigning delivery IDs. `infrai.py` owns the exact `POST /v1/queue/publish` boundary, including envelope parsing and rate-limit backoff.

## Verify the decision

Run:

```bash
pytest -q
```

The focused test supplies one delivered event, one proof record, and a subscriber list containing a duplicate merchant. It expects exactly two publishes in stable subscriber order, distinct delivery IDs, the same proof metadata in both messages, and no publish when delivery proof is absent.

## Scope

This example ends after queue acceptance. Subscriber workers, callback authentication, and proof-file storage policies belong to the consuming system and are intentionally outside this decision record.

## License

MIT

## Before this ships: Shipment Subscriber Fanout Fanout Logistics Python A

The snippet above stays copy-paste simple. Before you ship, a few **required** steps: The details below apply to Shipment Subscriber Fanout Fanout Logistics Python A.

**Account & key**

**Shipment Subscriber Fanout Fanout Logistics Python A:** Create a key at the [Infrai console](https://infrai.cc) — one wallet for AI, email, storage and more, each a plain REST call. Managing credit and limits: https://docs.infrai.cc.

**Shipment Subscriber Fanout Fanout Logistics Python A: Scheduled / background work**
- **Shipment Subscriber Fanout Fanout Logistics Python A:** Server-side jobs keep running and **consuming credit** — monitor `GET /v1/account/usage` and set an auto-recharge threshold.
- **Shipment Subscriber Fanout Fanout Logistics Python A:** Make handlers idempotent and use the queue's ack/retry so a redelivery doesn't double-process.
