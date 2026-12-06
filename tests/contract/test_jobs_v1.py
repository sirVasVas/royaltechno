from __future__ import annotations

import asyncio
import json
import time

import httpx
import pytest

from royaltechno.api_v1 import USER_AGENT, APIError, RoyalTechnoAPI


def test_v1_methods_headers_payload_and_error_preservation():
    calls = []

    def handler(request):
        calls.append(request)
        if request.url.path.endswith("/models"):
            return httpx.Response(200, json={"data": []})
        if request.url.path.endswith("/jobs"):
            return httpx.Response(
                201,
                json={
                    "id": "j1",
                    "status": "queued",
                    "cost_usd_cents": 0,
                    "urls": ["https://example.test/a"],
                },
            )
        return httpx.Response(
            422,
            json={
                "error": {
                    "code": "invalid_input",
                    "message": "bad",
                    "param": "input.prompt",
                    "request_id": "r1",
                }
            },
        )

    api = RoyalTechnoAPI("test-secret", transport=httpx.MockTransport(handler))
    api.models()
    status, job, _ = api.create_job(
        {"model": "m", "input": {"prompt": "x"}}, "f9ff4f2e-cceb-43d6-a64a-68b83c819ee0"
    )
    assert status == 201
    assert job["cost_usd_cents"] == 0
    assert job["urls"] == ["https://example.test/a"]
    with pytest.raises(APIError) as caught:
        api.request("GET", "/account")
    assert caught.value.as_dict()["param"] == "input.prompt"
    api.close()
    assert calls[0].headers["Authorization"] == "Bearer test-secret"
    assert calls[0].headers["User-Agent"] == USER_AGENT
    assert json.loads(calls[1].content) == {"model": "m", "input": {"prompt": "x"}}
    assert calls[1].headers["Idempotency-Key"].endswith("819ee0")


def test_redirect_is_not_followed():
    api = RoyalTechnoAPI(
        "key",
        transport=httpx.MockTransport(
            lambda request: httpx.Response(302, headers={"Location": "/account"})
        ),
    )
    with pytest.raises(APIError) as caught:
        api.models()
    assert caught.value.status_code == 302
    api.close()


def test_job_read_and_cancel_routes():
    calls = []

    def handler(request):
        calls.append((request.method, request.url.path, dict(request.headers)))
        return httpx.Response(200, json={"id": "job/1", "status": "processing"})

    api = RoyalTechnoAPI("test-key", transport=httpx.MockTransport(handler))
    api.get_job("job/1", etag='W/"v1"')
    api.cancel_job("job/1")
    api.close()
    assert calls[0][0:2] == ("GET", "/v1/jobs/job/1")
    assert calls[0][2]["if-none-match"] == 'W/"v1"'
    assert calls[1][0:2] == ("POST", "/v1/jobs/job/1/cancel")


def test_timeout_is_bounded_and_transport_diagnostics_hide_credentials():
    observed = []

    def handler(request):
        observed.append(request.extensions.get("timeout"))
        raise httpx.ReadTimeout("Bearer test-secret")

    api = RoyalTechnoAPI(
        "test-secret", timeout=0.25, transport=httpx.MockTransport(handler)
    )
    with pytest.raises(APIError) as caught:
        api.models()
    api.close()
    assert observed == [{"connect": 0.25, "read": 0.25, "write": 0.25, "pool": 0.25}]
    assert "test-secret" not in str(caught.value)
    assert "test-secret" not in str(caught.value.as_dict())


def test_deadline_bound_request_keeps_configured_http_timeout():
    observed = []

    class SlowStream(httpx.AsyncByteStream):
        def __init__(self, read_timeout):
            self.read_timeout = read_timeout

        async def __aiter__(self):
            await asyncio.sleep(0.1)
            if self.read_timeout is not None and self.read_timeout < 0.1:
                raise httpx.ReadTimeout("read exceeded configured budget")
            yield b'{"id":"job-1","status":"processing"}'

        async def aclose(self):
            return None

    class SlowTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request):
            timeouts = request.extensions["timeout"]
            observed.append(timeouts)
            return httpx.Response(
                200,
                headers={"Content-Type": "application/json"},
                stream=SlowStream(timeouts["read"]),
            )

        async def aclose(self):
            return None

    api = RoyalTechnoAPI(
        "test-key", timeout=0.03, async_transport_factory=SlowTransport
    )
    try:
        with pytest.raises(APIError) as caught:
            api.request("GET", "/jobs/job-1", deadline=time.monotonic() + 1)
    finally:
        api.close()

    assert caught.value.as_dict()["code"] == "http_timeout"
    assert observed == [{"connect": 0.03, "read": 0.03, "write": 0.03, "pool": 0.03}]


def test_api_client_makes_one_attempt_without_redirects_or_retries():
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(503, json={"error": {"code": "server_busy"}})

    api = RoyalTechnoAPI("test-key", transport=httpx.MockTransport(handler))
    with pytest.raises(APIError):
        api.models()
    api.close()
    assert len(calls) == 1
