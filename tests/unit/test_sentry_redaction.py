import json

from app.telemetry.sentry import init_sentry, init_sentry_from_env, sentry_before_send

JWT = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTYifQ.c2lnbmF0dXJlMTIz"


def _event():
    return {
        "message": "boom for a@b.com",
        "request": {
            "url": "http://x/v1/shared/SHARETOKEN123/open",
            "data": {"content": "secret chat text"},
            "headers": {"Authorization": f"Bearer {JWT}", "Cookie": "sid=1"},
            "cookies": {"sid": "1"},
        },
        "extra": {
            "api_key": "sk-abcdefghijklmnopqrstuv", "otp": "123456", "promo_code": "X1",
            "user_email": "me@example.com", "razorpay_payment_id": "pay_ABCdef12345678",
            "document": "doc body", "note": f"token {JWT} and order_ABCdef12345678",
            "status_code": 500, "invite_token": "inv", "db_password": "pw",
        },
        "exception": {"values": [{"type": "ValueError", "value": "bad me@example.com"}]},
    }


def test_before_send_strips_everything_sensitive():
    out = sentry_before_send(_event(), None)
    blob = json.dumps(out)
    for leak in ("secret chat text", JWT, "Cookie", "sk-abcdef", "123456", "me@example.com", "a@b.com",
                 "pay_ABC", "order_ABC", "doc body", "SHARETOKEN123", "pw\""):
        assert leak not in blob, leak
    assert "data" not in out["request"] and "headers" not in out["request"]
    assert out["extra"]["status_code"] == 500
    assert out["exception"]["values"][0]["type"] == "ValueError"
    assert out["message"].startswith("boom")


def test_no_dsn_is_a_noop(monkeypatch):
    monkeypatch.delenv("SENTRY_DSN", raising=False)
    assert init_sentry("", "test") is False
    assert init_sentry_from_env("test") is False


def test_init_with_dsn_accepts_all_options():
    import sentry_sdk

    assert init_sentry("http://k@localhost:1/1", "test", "abc123") is True
    client = sentry_sdk.get_client()
    assert client.options["traces_sample_rate"] == 0.05
    assert client.options["release"] == "abc123"
    sentry_sdk.get_global_scope().set_client(None)
