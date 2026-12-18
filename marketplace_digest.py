"""Weekly marketplace digest service with a queue-backed order handoff."""

from __future__ import annotations

import hashlib
import os
import time
from dataclasses import dataclass
from typing import Any

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field


BASE_URL = "https://api.infrai.cc"


class InfraiError(Exception):
    def __init__(self, code: str, detail: dict[str, Any], status_code: int) -> None:
        super().__init__(code)
        self.code = code
        self.detail = detail
        self.status_code = status_code


@dataclass
class InfraiClient:
    api_key: str
    base_url: str = BASE_URL
    max_attempts: int = 4
    queue: str = "marketplace-digest"

    @classmethod
    def from_environment(cls) -> "InfraiClient":
        return cls(
            api_key=os.environ["INFRAI_API_KEY"],
            queue=os.environ.get("DIGEST_QUEUE", "marketplace-digest"),
        )

    def request(
        self,
        method: str,
        path: str,
        *,
        payload: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        headers = {"Authorization": f"Bearer {self.api_key}"}
        if idempotency_key:
            headers["Idempotency-Key"] = idempotency_key

        for attempt in range(self.max_attempts):
            response = httpx.request(
                method=method,
                url=f"{self.base_url}{path}",
                json=payload,
                headers=headers,
                timeout=20.0,
            )
            envelope = response.json()
            if not envelope.get("ok"):
                error = envelope.get("error") or {}
                if response.status_code == 429 and attempt + 1 < self.max_attempts:
                    retry_after = response.headers.get("Retry-After")
                    delay = float(retry_after) if retry_after else 2**attempt
                    time.sleep(delay)
                    continue
                raise InfraiError(
                    str(error.get("code", "INFRAI_REQUEST_REJECTED")),
                    error,
                    response.status_code,
                )
            return envelope.get("data") or {}

        raise RuntimeError("retry loop ended unexpectedly")

    def create_cron(self, cron_expr: str, task: str) -> dict[str, Any]:
        return self.request(
            "POST",
            "/v1/cron/create",
            payload={"cron_expr": cron_expr, "task": task},
            idempotency_key=_stable_key("weekly-digest-schedule", cron_expr, task),
        )

    def publish(self, payload: dict[str, Any], digest_key: str) -> dict[str, Any]:
        return self.request(
            "POST",
            "/v1/queue/publish",
            payload={"queue": self.queue, "payload": payload},
            idempotency_key=_stable_key("digest-publish", digest_key),
        )

    def consume(self, max_messages: int, visibility_timeout: int) -> dict[str, Any]:
        return self.request(
            "POST",
            "/v1/queue/consume",
            payload={
                "queue": self.queue,
                "max_messages": max_messages,
                "visibility_timeout": visibility_timeout,
            },
        )

    def ack(self, message_id: str) -> dict[str, Any]:
        return self.request(
            "POST",
            "/v1/queue/ack",
            payload={"queue": self.queue, "message_id": message_id},
            idempotency_key=_stable_key("digest-ack", message_id),
        )


class SellerAsset(BaseModel):
    seller_id: str
    asset_id: str
    active: bool = True


class BuyerUpdate(BaseModel):
    buyer_id: str
    opted_in: bool
    update_count: int = Field(ge=0)


class OrderHandoff(BaseModel):
    order_id: str
    seller_id: str
    ready: bool


class WeeklyDigestRequest(BaseModel):
    week: str
    seller_assets: list[SellerAsset]
    buyer_updates: list[BuyerUpdate]
    order_handoffs: list[OrderHandoff]


class WorkerRequest(BaseModel):
    max_messages: int = Field(default=10, ge=1, le=100)
    visibility_timeout: int = Field(default=60, ge=1, le=3600)


def _stable_key(*parts: str) -> str:
    joined = "\x1f".join(parts).encode("utf-8")
    return hashlib.sha256(joined).hexdigest()


def build_digest(request: WeeklyDigestRequest) -> dict[str, Any] | None:
    recipients = sorted(
        update.buyer_id
        for update in request.buyer_updates
        if update.opted_in and update.update_count > 0
    )
    if not recipients:
        return None

    active_asset_count = sum(asset.active for asset in request.seller_assets)
    ready_order_ids = sorted(
        handoff.order_id for handoff in request.order_handoffs if handoff.ready
    )
    return {
        "kind": "marketplace_weekly_digest",
        "week": request.week,
        "recipient_ids": recipients,
        "active_asset_count": active_asset_count,
        "ready_order_ids": ready_order_ids,
    }


app = FastAPI(title="Marketplace digest handoff")


@app.exception_handler(InfraiError)
async def handle_infrai_error(_: Request, error: InfraiError) -> JSONResponse:
    caller_status = error.status_code if 400 <= error.status_code < 500 else 502
    return JSONResponse(
        status_code=caller_status,
        content={"error": {"code": error.code, "detail": error.detail}},
    )


@app.post("/jobs/weekly-digest")
def queue_weekly_digest(body: WeeklyDigestRequest) -> dict[str, Any]:
    digest = build_digest(body)
    if digest is None:
        return {"status": "skipped", "reason": "no_subscribed_updates"}

    InfraiClient.from_environment().publish(digest, body.week)
    return {
        "status": "queued",
        "week": body.week,
        "recipient_count": len(digest["recipient_ids"]),
        "ready_order_count": len(digest["ready_order_ids"]),
    }


@app.post("/workers/digest-handoff")
def process_digest_handoff(body: WorkerRequest) -> dict[str, Any]:
    client = InfraiClient.from_environment()
    batch = client.consume(body.max_messages, body.visibility_timeout)
    messages = batch.get("messages") or []
    completed: list[str] = []
    for message in messages:
        message_id = str(message["message_id"])
        client.ack(message_id)
        completed.append(message_id)
    return {"status": "completed", "message_ids": completed}

