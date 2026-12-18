from marketplace_digest import BuyerUpdate, OrderHandoff, SellerAsset, WeeklyDigestRequest, build_digest
from marketplace_digest import InfraiClient
import httpx


def test_queue_requests_share_configured_queue(monkeypatch) -> None:
    monkeypatch.setenv("INFRAI_API_KEY", "test-key")
    monkeypatch.setenv("DIGEST_QUEUE", "test-digest")
    requests = []

    def request(**kwargs):
        requests.append((kwargs["url"], kwargs["json"]))
        return httpx.Response(200, json={"ok": True, "data": {}})

    monkeypatch.setattr(httpx, "request", request)
    client = InfraiClient.from_environment()
    client.publish({"week": "test-week"}, "test-week")
    client.consume(10, 60)
    client.ack("test-message")
    assert requests == [
        ("https://api.infrai.cc/v1/queue/publish", {
            "queue": "test-digest", "payload": {"week": "test-week"},
        }),
        ("https://api.infrai.cc/v1/queue/consume", {
            "queue": "test-digest", "max_messages": 10, "visibility_timeout": 60,
        }),
        ("https://api.infrai.cc/v1/queue/ack", {
            "queue": "test-digest", "message_id": "test-message",
        }),
    ]


def test_digest_excludes_opted_out_buyers_and_unready_orders() -> None:
    request = WeeklyDigestRequest(
        week="2026-W36",
        seller_assets=[
            SellerAsset(seller_id="seller-7", asset_id="asset-a", active=True),
            SellerAsset(seller_id="seller-7", asset_id="asset-b", active=False),
        ],
        buyer_updates=[
            BuyerUpdate(buyer_id="buyer-private", opted_in=False, update_count=4),
            BuyerUpdate(buyer_id="buyer-ready", opted_in=True, update_count=2),
            BuyerUpdate(buyer_id="buyer-quiet", opted_in=True, update_count=0),
        ],
        order_handoffs=[
            OrderHandoff(order_id="order-ready", seller_id="seller-7", ready=True),
            OrderHandoff(order_id="order-open", seller_id="seller-7", ready=False),
        ],
    )

    assert build_digest(request) == {
        "kind": "marketplace_weekly_digest",
        "week": "2026-W36",
        "recipient_ids": ["buyer-ready"],
        "active_asset_count": 1,
        "ready_order_ids": ["order-ready"],
    }


def test_digest_is_skipped_without_subscribed_updates() -> None:
    request = WeeklyDigestRequest(
        week="2026-W36",
        seller_assets=[],
        buyer_updates=[BuyerUpdate(buyer_id="buyer-quiet", opted_in=True, update_count=0)],
        order_handoffs=[],
    )

    assert build_digest(request) is None

