"""Sentry error reporting with personal data stripped before anything leaves the process.

A no-op without SENTRY_DSN. `sentry_before_send` is pure Python and has no imports from the service.
"""

import os
import re
from collections.abc import Mapping
from typing import Any

REDACTED = "[redacted]"

# Whole key names that are dropped regardless of value.
_EXACT_KEYS = frozenset(
    {
        "authorization", "cookie", "set-cookie", "cookies", "data", "body", "content", "text",
        "message", "messages", "prompt", "document", "documents", "email", "billing_email",
        "customer_email", "contact", "phone", "jwt", "bearer", "share_token", "invite_token",
        "razorpay_payment_id", "razorpay_order_id", "razorpay_signature", "razorpay_subscription_id",
    }
)
# Substrings that make a key sensitive (key, token, secret, password, credential, otp, code).
_KEY_PARTS = ("key", "token", "secret", "password", "passwd", "credential", "otp", "code", "razorpay")
# Keys named like a part but harmless and useful for triage.
_ALLOWED_KEYS = frozenset({"status_code", "error_code", "exit_code", "http_status_code", "code_version"})

_EMAIL = re.compile(r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")
_JWT = re.compile(r"eyJ[A-Za-z0-9_\-]{5,}\.[A-Za-z0-9_\-]{5,}\.[A-Za-z0-9_\-]*")
_BEARER = re.compile(r"(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/=\-]{8,}")
_RAZORPAY = re.compile(r"\b(?:pay|order|sub|rfnd|cust|plan|inv|acc)_[A-Za-z0-9]{8,}\b")
_URL_TOKEN = re.compile(r"(?i)(/(?:share|shared|invite|invites)/)[^/?#\s]+")
_API_KEY = re.compile(r"\b(?:sk|pk|rk|gsk|AIza|nvapi|xox[abp])[-_A-Za-z0-9]{16,}")


def _sensitive_key(key: Any) -> bool:
    k = str(key).lower()
    if k in _ALLOWED_KEYS:
        return False
    return k in _EXACT_KEYS or any(p in k for p in _KEY_PARTS)


def _scrub_str(value: str) -> str:
    value = _JWT.sub(REDACTED, value)
    value = _BEARER.sub(REDACTED, value)
    value = _EMAIL.sub(REDACTED, value)
    value = _RAZORPAY.sub(REDACTED, value)
    value = _API_KEY.sub(REDACTED, value)
    return _URL_TOKEN.sub(r"\1" + REDACTED, value)


def redact(value: Any) -> Any:
    """A copy of `value` with sensitive keys blanked and secrets masked inside strings."""
    if isinstance(value, Mapping):
        return {k: REDACTED if _sensitive_key(k) else redact(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [redact(v) for v in value]
    if isinstance(value, str):
        return _scrub_str(value)
    return value


def _strip_keys(v: Any) -> Any:
    """Like redact() but keeps the 'message' key of a Sentry logentry."""
    if isinstance(v, Mapping):
        return {k: _strip_keys(x) if k != "params" else REDACTED for k, x in v.items()}
    return redact(v)


def sentry_before_send(event: dict[str, Any], hint: Any) -> dict[str, Any] | None:
    request = event.get("request")
    if isinstance(request, dict):
        for field in ("data", "cookies", "headers", "query_string"):
            request.pop(field, None)
    keep = {k: event[k] for k in ("message", "logentry") if k in event}
    result: dict[str, Any] = redact(event)
    for k, v in keep.items():  # the event's own headline is ours, not user content: scrub strings only
        result[k] = _strip_keys(v)
    return result


def init_sentry(dsn: str, environment: str, release: str | None = None) -> bool:
    """Start Sentry. Returns False (and does nothing) when `dsn` is empty or sentry-sdk is missing."""
    if not dsn:
        return False
    try:
        import sentry_sdk
    except ImportError:
        return False
    sentry_sdk.init(
        dsn=dsn,
        environment=environment,
        release=release or None,
        traces_sample_rate=0.05,
        max_request_body_size="never",
        before_send=sentry_before_send,  # type: ignore[arg-type]
    )
    return True


def init_sentry_from_env(default_environment: str) -> bool:
    """SENTRY_DSN / SENTRY_ENVIRONMENT (defaults to the service ENVIRONMENT) / SENTRY_RELEASE (git sha)."""
    return init_sentry(
        os.environ.get("SENTRY_DSN", "").strip(),
        os.environ.get("SENTRY_ENVIRONMENT", "").strip() or default_environment,
        os.environ.get("SENTRY_RELEASE", "").strip() or os.environ.get("GIT_SHA", "").strip() or None,
    )


def capture_error(exc: BaseException | None = None, **context: Any) -> None:
    """Report one failure. Call it once per event, at the point it is given up on (DLQ / fatal), not per retry."""
    try:
        import sentry_sdk
    except ImportError:
        return
    if sentry_sdk.get_client().dsn is None:
        return
    with sentry_sdk.new_scope() as scope:
        for k, v in context.items():
            scope.set_tag(k, str(v)[:64])
        if exc is not None:
            sentry_sdk.capture_exception(exc)
        else:
            sentry_sdk.capture_message(str(context.get("event", "error")), level="error")


def structlog_sentry_processor(_: Any, method_name: str, event_dict: Any) -> Any:
    """Structlog processor: every error/critical log line (worker loops, consumers) is captured once."""
    if method_name in ("error", "critical", "exception"):
        exc = event_dict.get("exc_info")
        capture_error(exc if isinstance(exc, BaseException) else None, event=event_dict.get("event"))
    return event_dict
