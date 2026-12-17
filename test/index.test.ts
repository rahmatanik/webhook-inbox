import { test } from "node:test";
import assert from "node:assert/strict";
import { createInbox, deliveryId } from "../src/index.ts";

test("processes once and returns the cached result for duplicates", async () => {
  let calls = 0;
  const inbox = createInbox<{ n: number }, number>({ handler: (p) => { calls++; return p.n * 2; } });
  assert.deepEqual(await inbox.receive("a", { n: 2 }), { status: "processed", attempts: 1, result: 4 });
  assert.deepEqual(await inbox.receive("a", { n: 2 }), { status: "duplicate", attempts: 1, result: 4 });
  assert.equal(calls, 1);
});

test("concurrent deliveries of the same id share one handler run", async () => {
  let calls = 0;
  const inbox = createInbox<null, string>({ handler: async () => { calls++; await new Promise((r) => setTimeout(r, 20)); return "ok"; } });
  const [a, b] = await Promise.all([inbox.receive("x", null), inbox.receive("x", null)]);
  assert.equal(calls, 1);
  assert.deepEqual([a.status, b.status].sort(), ["duplicate", "processed"]);
});

test("failed events are retried, then dead-lettered", async () => {
  let calls = 0;
  const inbox = createInbox<null, void>({ maxAttempts: 3, handler: () => { calls++; throw new Error("boom"); } });
  assert.equal((await inbox.receive("e", null)).status, "failed");
  assert.equal((await inbox.receive("e", null)).status, "failed");
  const last = await inbox.receive("e", null);
  assert.deepEqual([last.status, last.attempts, last.error], ["dead", 3, "boom"]);
  assert.equal((await inbox.receive("e", null)).status, "dead");
  assert.equal(calls, 3);
  assert.equal((await inbox.deadLetters())[0]!.id, "e");
});

test("a retry can succeed, and reset replays a dead event", async () => {
  let fail = true;
  const inbox = createInbox<null, string>({ maxAttempts: 1, handler: () => { if (fail) throw new Error("x"); return "fine"; } });
  assert.equal((await inbox.receive("r", null)).status, "dead");
  fail = false;
  await inbox.reset("r");
  assert.deepEqual(await inbox.receive("r", null), { status: "processed", attempts: 1, result: "fine" });
});

test("expired entries are processed again", async () => {
  let t = 0, calls = 0;
  const inbox = createInbox<null, number>({ ttlMs: 100, now: () => t, handler: () => ++calls });
  await inbox.receive("t", null);
  t = 50; assert.equal((await inbox.receive("t", null)).status, "duplicate");
  t = 500; assert.equal((await inbox.receive("t", null)).status, "processed");
});

test("finds delivery ids in provider headers or the payload", () => {
  assert.equal(deliveryId({ "X-GitHub-Delivery": "g1" }), "g1");
  assert.equal(deliveryId({ "x-shopify-webhook-id": ["s1"] }), "s1");
  assert.equal(deliveryId({}, { id: "evt_1" }), "evt_1");
  assert.equal(deliveryId({}, {}), undefined);
});
