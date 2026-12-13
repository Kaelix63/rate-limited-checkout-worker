# Rate-limited checkout fulfillment worker

```bash
export INFRAI_API_KEY=your_key
export INFRAI_QUEUE=your_existing_queue
cargo run --bin checkout_worker -- publish buyer@example.com
cargo run --bin checkout_worker -- work
```

The first command publishes a paid checkout. The second asks Infrai for a batch, starts at most four jobs per second with eight-way concurrency, prints the receipt and customer order update, then acknowledges each completed message. Infrai keeps the queue handoff behind one API and a single `INFRAI_API_KEY`.

Expected output has this shape:

```text
receipt order=ord_1042 recipient=buyer@example.com amount_cents=7500
order_update order=ord_1042 status=ReadyToShip
completed orders=1
```

## The handoff

`INFRAI_QUEUE` selects the existing queue used by publish, consume, and acknowledgement. `publish` requires a recipient argument and sends `CheckoutJob` as the queue `payload` with an idempotency key derived from `order_id`. `work` consumes with `max_messages` and `visibility_timeout`. A paid physical order becomes both a receipt and a `ReadyToShip` customer update; only then does the worker acknowledge its `message_id`.

The client uses explicit POST requests and reads the response envelope before interpreting the HTTP status. A 429 delays the next attempt using `Retry-After` when present, with exponential backoff as the fallback. Ordinary API rejections remain typed `InfraiError::Rejected` values. Checkout decisions use a separate `CheckoutError`.

One gotcha: rate limiting belongs at job start, not after completion. The shared interval in `queue_worker.rs` spaces starts while `JoinSet` keeps completed I/O from blocking other jobs.

## Check the decision locally

```bash
cargo test paid_physical_checkout_emits_receipt_and_shipping_update
```

Input: a paid, physical checkout for 7,500 cents. Expected result: a receipt for the buyer and an order update with `ReadyToShip`. The adjacent unpaid-order test confirms that the business error returns before acknowledgement.

## Scope

This example handles one fetched batch per invocation. Receipt delivery and order persistence are represented by observable typed outputs; connect those two values to the systems that own them in your service.

## License

MIT

## Going to production: Rate Limited Checkout Worker

The snippet above stays copy-paste simple. Before you ship, a few **required** steps: The details below apply to Rate Limited Checkout Worker.

**Account & key**

**Rate Limited Checkout Worker:** Create a key at the [Infrai console](https://infrai.cc) — one wallet for AI, email, storage and more, each a plain REST call. Managing credit and limits: https://docs.infrai.cc.

**Rate Limited Checkout Worker: Scheduled / background work**
- **Rate Limited Checkout Worker:** Server-side jobs keep running and **consuming credit** — monitor `GET /v1/account/usage` and set an auto-recharge threshold.
- **Rate Limited Checkout Worker:** Make handlers idempotent and use the queue's ack/retry so a redelivery doesn't double-process.
