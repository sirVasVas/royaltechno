"""One-attempt HTTPX transport for the RoyalTechno v1 contract."""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Callable
from typing import Any

import httpx

BASE_URL = "https://api.royaltechno.cc/v1"
USER_AGENT = "royaltechno-cli/0.1 (Python; API v1)"
JOB_STATUSES = frozenset({"queued", "processing", "succeeded", "failed", "canceled"})


def is_job_snapshot(value: Any, expected_id: str | None = None) -> bool:
    """Return whether a value satisfies the v1 job identity and state contract."""
    if not isinstance(value, dict):
        return False
    job_id = value.get("id")
    status = value.get("status")
    return (
        isinstance(job_id, str)
        and bool(job_id)
        and (expected_id is None or job_id == expected_id)
        and isinstance(status, str)
        and status in JOB_STATUSES
    )


class APIError(Exception):
    def __init__(self, payload: dict[str, Any], status_code: int | None = None):
        info = payload.get("error", payload)
        if not isinstance(info, dict):
            info = {"message": str(info)}
        self.details = dict(info)
        self.status_code = status_code
        self.retry_after = None
        super().__init__(str(info.get("message", "RoyalTechno API request failed")))

    def as_dict(self) -> dict[str, Any]:
        error = dict(self.details)
        error.setdefault("code", "api_error")
        error.setdefault("message", str(self))
        if self.status_code is not None:
            error.setdefault("http_status", self.status_code)
        if self.retry_after is not None:
            error.setdefault("retry_after", self.retry_after)
        return error


class RoyalTechnoAPI:
    def __init__(
        self,
        api_key: str,
        timeout: float = 30,
        transport: httpx.BaseTransport | None = None,
        async_transport_factory: Callable[[], httpx.AsyncBaseTransport] | None = None,
    ):
        if not api_key:
            raise ValueError("ROYALTECHNO_API_KEY is required")
        self._api_key = api_key
        self._async_transport_factory = async_transport_factory
        self._client = httpx.Client(
            base_url=BASE_URL,
            timeout=httpx.Timeout(timeout),
            transport=transport,
            follow_redirects=False,
            headers={"Authorization": f"Bearer {api_key}", "User-Agent": USER_AGENT},
        )

    def close(self) -> None:
        self._client.close()

    def request(
        self,
        method: str,
        path: str,
        *,
        json_body: Any = None,
        headers: dict[str, str] | None = None,
        deadline: float | None = None,
    ) -> tuple[int, dict[str, Any], httpx.Headers]:
        if deadline is not None:
            return self._request_with_deadline(
                method, path, json_body=json_body, headers=headers, deadline=deadline
            )
        try:
            response = self._client.request(
                method, path, json=json_body, headers=headers
            )
        except httpx.TimeoutException as exc:
            raise APIError(
                {"code": "http_timeout", "message": "HTTP request timed out"}
            ) from exc
        except httpx.HTTPError as exc:
            # Exception text may include the request and its credentials.
            raise APIError(
                {"code": "http_error", "message": "HTTP transport failed"}
            ) from exc
        return _decode_response(response)

    def _request_with_deadline(
        self,
        method: str,
        path: str,
        *,
        json_body: Any,
        headers: dict[str, str] | None,
        deadline: float,
    ) -> tuple[int, dict[str, Any], httpx.Headers]:
        async def send():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError
            async with httpx.AsyncClient(
                base_url=BASE_URL,
                timeout=self._client.timeout,
                transport=(
                    self._async_transport_factory()
                    if self._async_transport_factory
                    else None
                ),
                follow_redirects=False,
                headers={
                    "Authorization": f"Bearer {self._api_key}",
                    "User-Agent": USER_AGENT,
                },
            ) as client:
                async with asyncio.timeout(remaining):
                    response = await client.request(
                        method, path, json=json_body, headers=headers
                    )
                    return _decode_response(response)

        try:
            return asyncio.run(send())
        except TimeoutError as exc:
            raise APIError(
                {"code": "http_timeout", "message": "HTTP request timed out"}
            ) from exc
        except httpx.TimeoutException as exc:
            raise APIError(
                {"code": "http_timeout", "message": "HTTP request timed out"}
            ) from exc
        except httpx.HTTPError as exc:
            # Exception text may include the request and credentials.
            raise APIError(
                {"code": "http_error", "message": "HTTP transport failed"}
            ) from exc

    def models(self):
        return self.request("GET", "/models")[1]

    def account(self):
        return self.request("GET", "/account")[1]

    def create_job(self, body: dict[str, Any], key: str):
        return self.request(
            "POST", "/jobs", json_body=body, headers={"Idempotency-Key": key}
        )

    def get_job(self, job_id: str, *, etag: str | None = None):
        headers = {"If-None-Match": etag} if etag else None
        return self.request("GET", f"/jobs/{job_id}", headers=headers)

    def cancel_job(self, job_id: str):
        return self.request("POST", f"/jobs/{job_id}/cancel")


def _decode_response(response: httpx.Response):
    if response.status_code == 304:
        return 304, {}, response.headers
    try:
        payload = response.json()
    except (json.JSONDecodeError, ValueError):
        payload = {}
    if not 200 <= response.status_code < 300:
        error = APIError(
            payload if isinstance(payload, dict) else {}, response.status_code
        )
        error.retry_after = response.headers.get("Retry-After")
        raise error
    return (
        response.status_code,
        payload if isinstance(payload, dict) else {"data": payload},
        response.headers,
    )
