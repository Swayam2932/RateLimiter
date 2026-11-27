import io
import json
import unittest
from unittest.mock import patch

from urllib.error import HTTPError
from ratelimiter_client import RateLimiterClient


def response(allowed):
    return json.dumps({
        "allowed": allowed, "remaining": 0, "limit": 10,
        "reset_at_unix": 123, "retry_after_ms": 1000,
        "rule_id": "test", "algorithm_used": "TOKEN_BUCKET",
    }).encode()


class FakeResponse:
    status = 200

    def __init__(self, payload):
        self.payload = payload

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def read(self):
        return self.payload


class ClientTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.client = RateLimiterClient("http://rate-limiter.test")

    def test_allowed_response(self):
        with patch("ratelimiter_client.urlopen", return_value=FakeResponse(response(True))):
            result = self.client.check("u1", "/ok")
        self.assertTrue(result.allowed)
        self.assertEqual(result.rule_id, "test")

    def test_429_is_a_decision(self):
        error = HTTPError(self.client.endpoint, 429, "limited", None, io.BytesIO(response(False)))
        with patch("ratelimiter_client.urlopen", side_effect=error):
            result = self.client.check("u1", "/limited", cost=3)
        self.assertFalse(result.allowed)
        self.assertEqual(result.retry_after_ms, 1000)

    def test_invalid_request_fails_before_network(self):
        with self.assertRaises(ValueError):
            self.client.check("", "/ok")


if __name__ == "__main__":
    unittest.main()
