# webhook-inbox

[![CI](https://github.com/rahmatanik/webhook-inbox/actions/workflows/ci.yml/badge.svg)](https://github.com/rahmatanik/webhook-inbox/actions/workflows/ci.yml) ![TypeScript](https://img.shields.io/badge/TypeScript-strict-3178C6?logo=typescript&logoColor=white) ![Node](https://img.shields.io/badge/node-%3E%3D22.6-339933?logo=node.js&logoColor=white) ![Zero deps](https://img.shields.io/badge/dependencies-0-brightgreen) ![License](https://img.shields.io/badge/license-MIT-blue)

Webhook senders retry. Retries arrive twice, in parallel, or three hours later — and your handler
must not create two invoices. `webhook-inbox` wraps any handler with idempotency, attempt tracking and a
dead-letter list, in ~100 lines and zero dependencies.

```ts
import { createInbox, deliveryId } from "webhook-inbox";

const inbox = createInbox({
  maxAttempts: 5,
  handler: async (event, { id, attempt }) => createOrder(event),   // your logic
});

app.post("/webhooks/shop", async (req, res) => {
  const id = deliveryId(req.headers, req.body) ?? crypto.randomUUID();
  const out = await inbox.receive(id, req.body);
  res.status(out.status === "failed" ? 500 : 200).json({ status: out.status });
});

await inbox.deadLetters();   // events that exhausted their attempts
```

| Outcome | Meaning | Respond |
|---|---|---|
| `processed` | handler ran now | 2xx |
| `duplicate` | already handled (or running) — cached result returned | 2xx |
| `failed` | handler threw; sender should retry | 5xx |
| `dead` | gave up after `maxAttempts` | 2xx (stop the retries) |

The default store is in-memory. Implement the 3-method `Store` interface (`get`, `set`, `entries`)
to back it with Redis or SQL when you run more than one process.

Pair it with [webhook-signature-verify](https://github.com/rahmatanik/webhook-signature-verify) to authenticate the sender first.

## License

MIT © Rahmat Ullah
