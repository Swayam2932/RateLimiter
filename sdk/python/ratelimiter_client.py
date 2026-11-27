"""Small synchronous client for the distributed rate limiter HTTP API."""

from dataclasses import dataclass
import json
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


@dataclass(frozen=True)
class Decision:
    allowed: bool
    remaining: int
    limit: int
    reset_at_unix: int
    retry_after_ms: int
    rule_id: str | None = None
    algorithm_used: str = ""
    degraded: bool = False


class RateLimiterError(RuntimeError):
    def __init__(self, message: str, status: int | None = None):
        super().__init__(message)
        self.status = status


class RateLimiterClient:
    def __init__(self, base_url: str, *, headers: dict[str, str] | None = None,
                 timeout: float = 2.0):
        self.endpoint = base_url.rstrip("/") + "/v1/check"
        self.headers = {"Content-Type": "application/json", **(headers or {})}
        self.timeout = timeout

    def check(self, client_id: str, endpoint: str, cost: int = 1) -> Decision:
        if not client_id or not endpoint or cost <= 0:
            raise ValueError("client_id, endpoint, and a positive cost are required")
        body = json.dumps({"client_id": client_id, "endpoint": endpoint,
                           "cost": cost}).encode("utf-8")
        request = Request(self.endpoint, data=body, headers=self.headers, method="POST")
        try:
            with urlopen(request, timeout=self.timeout) as response:
                return self._decision(response.read(), response.status)
        except HTTPError as error:
            payload = error.read()
            if error.code == 429:
                return self._decision(payload, error.code)
            raise RateLimiterError(payload.decode("utf-8", errors="replace"), error.code) from error
        except (TimeoutError, URLError) as error:
            raise RateLimiterError(f"rate limiter request failed: {error}") from error

    @staticmethod
    def _decision(payload: bytes, status: int) -> Decision:
        try:
            data = json.loads(payload)
            return Decision(
                allowed=bool(data["allowed"]), remaining=int(data["remaining"]),
                limit=int(data["limit"]), reset_at_unix=int(data["reset_at_unix"]),
                retry_after_ms=int(data["retry_after_ms"]), rule_id=data.get("rule_id"),
                algorithm_used=data.get("algorithm_used", ""),
                degraded=bool(data.get("degraded", False)),
            )
        except (KeyError, TypeError, ValueError, json.JSONDecodeError) as error:
            raise RateLimiterError(f"invalid rate limiter response (HTTP {status})") from error
