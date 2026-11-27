import { test } from "node:test";
import assert from "node:assert/strict";
import { RateLimiterClient } from "./client.mjs";

function testClient() {
  return new RateLimiterClient("http://rate-limiter.test", {
    fetchImpl: async (_url, options) => {
      const input = JSON.parse(options.body);
      const status = input.endpoint === "/limited" ? 429 : 200;
      return new Response(JSON.stringify({
        allowed: input.endpoint !== "/limited", remaining: 0, limit: 10,
        reset_at_unix: 123, retry_after_ms: 1000, rule_id: "test", algorithm_used: "TOKEN_BUCKET",
      }), { status, headers: { "content-type": "application/json" } });
    },
  });
}

test("returns allowed decisions", async () => {
  const decision = await testClient().check("u1", "/ok");
  assert.equal(decision.allowed, true);
  assert.equal(decision.ruleId, "test");
});

test("returns 429 as a normal rate-limit decision", async () => {
  const decision = await testClient().check("u1", "/limited", 3);
  assert.equal(decision.allowed, false);
  assert.equal(decision.retryAfterMs, 1000);
});

test("rejects invalid input locally", async () => {
  await assert.rejects(testClient().check("", "/ok"), TypeError);
});
