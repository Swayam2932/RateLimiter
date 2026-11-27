export class RateLimiterError extends Error {
  constructor(message, status = undefined) {
    super(message);
    this.name = "RateLimiterError";
    this.status = status;
  }
}

export class RateLimiterClient {
  constructor(baseURL, { headers = {}, timeoutMs = 2000, fetchImpl = fetch } = {}) {
    this.url = `${baseURL.replace(/\/$/, "")}/v1/check`;
    this.headers = { "content-type": "application/json", ...headers };
    this.timeoutMs = timeoutMs;
    this.fetch = fetchImpl;
  }

  async check(clientId, endpoint, cost = 1) {
    if (!clientId || !endpoint || !Number.isInteger(cost) || cost <= 0) {
      throw new TypeError("clientId, endpoint, and a positive integer cost are required");
    }
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), this.timeoutMs);
    try {
      const response = await this.fetch(this.url, {
        method: "POST",
        headers: this.headers,
        body: JSON.stringify({ client_id: clientId, endpoint, cost }),
        signal: controller.signal,
      });
      let payload;
      try {
        payload = await response.json();
      } catch (error) {
        throw new RateLimiterError(`invalid rate limiter response (HTTP ${response.status})`, response.status);
      }
      if (!response.ok && response.status !== 429) {
        throw new RateLimiterError(payload.error ?? `rate limiter returned HTTP ${response.status}`, response.status);
      }
      return {
        allowed: Boolean(payload.allowed),
        remaining: Number(payload.remaining),
        limit: Number(payload.limit),
        resetAtUnix: Number(payload.reset_at_unix),
        retryAfterMs: Number(payload.retry_after_ms),
        ruleId: payload.rule_id ?? null,
        algorithmUsed: payload.algorithm_used ?? "",
        degraded: Boolean(payload.degraded),
      };
    } catch (error) {
      if (error instanceof RateLimiterError || error instanceof TypeError) throw error;
      throw new RateLimiterError(`rate limiter request failed: ${error.message}`);
    } finally {
      clearTimeout(timer);
    }
  }
}
