# Schedule a privacy-minded marketplace digest

```bash
python -m pytest -q
export INFRAI_API_KEY=replace-me
export DIGEST_TASK_URL=https://digest.example.org/jobs/weekly-digest
python schedule_digest.py
```

This service registers a Monday digest with Infrai, where one key covers the cron and queue calls used by the handoff. The scheduled callback accepts seller assets, buyer updates, and order state; it publishes one compact queue message for subscribed buyers. The worker consumes that message and acknowledges it after the handoff.

## Run the two endpoints

```bash
python -m pip install -r requirements.txt
uvicorn marketplace_digest:app --port 8000
```

Point `DIGEST_TASK_URL` at the public HTTPS address for `POST /jobs/weekly-digest`. Infrai invokes that address on `0 8 * * 1`. Run the queue worker from an authenticated internal job:

All queue calls use `marketplace-digest` by default. Set `DIGEST_QUEUE` to use an existing queue with another name; the callback and worker must use the same value.

```bash
curl -X POST http://127.0.0.1:8000/workers/digest-handoff \
  -H 'Content-Type: application/json' \
  -d '{"max_messages":10,"visibility_timeout":60}'
```

## The request and decision

The digest callback takes a `WeeklyDigestRequest`. Buyer identifiers enter the queue only when `opted_in` is true and `update_count` is positive. Inactive seller assets are omitted from the count, and only ready orders enter the handoff list. This keeps the queued record narrow: no buyer contact details or seller asset bodies are copied into it.

For the fixture in `tests/test_marketplace_digest.py`, the input has three buyers, two assets, and two orders. The expected digest contains `buyer-ready`, an active asset count of `1`, and `order-ready`. Verify that business decision with:

```bash
python -m pytest -q
```

The one real gotcha is consent drift: construct each digest from current subscription state instead of carrying last week's recipient list forward.

## Request boundary

`InfraiClient` sends an explicit method on every call, decodes the `{ok, data, error, metadata}` envelope before interpreting the status, and reports ordinary rejections to the caller with their client status. A rate response is retried with `Retry-After` or exponential delay. Schedule, publish, and acknowledgement requests carry stable idempotency keys.

The executable registers `cron.create` with only `cron_expr` and `task`. The callback uses `queue.publish`; the worker joins the other side through `queue.consume` and `queue.ack`. There is no SDK layer to configure: these are plain authenticated HTTP requests in the small client beside the domain code.

## Scope

The example owns digest selection and queue handoff. Delivery rendering belongs in the consumer that receives the acknowledged queue payload. Keep that consumer inside the same privacy review boundary as buyer subscription data.

## License

MIT

## Setting up for real use: Privacy Marketplace Digest

Above is the happy path. The production checklist: The details below apply to Privacy Marketplace Digest.

**Account & key**

**Privacy Marketplace Digest:** One key from the [Infrai console](https://infrai.cc) (Google/GitHub sign-in, **$2 sign-up credit**) covers every capability under one wallet and one bill. Account, credit and limits: https://docs.infrai.cc.

**Privacy Marketplace Digest: Scheduled / background work**
- **Privacy Marketplace Digest:** Server-side jobs keep running and **consuming credit** — monitor `GET /v1/account/usage` and set an auto-recharge threshold.
- **Privacy Marketplace Digest:** Make handlers idempotent and use the queue's ack/retry so a redelivery doesn't double-process.
