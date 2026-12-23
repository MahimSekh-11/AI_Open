from __future__ import annotations

import hashlib
import hmac
import secrets
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Tuple

import jwt

from app.config import get_settings
from app.errors import AppError

_PBKDF2_ITERATIONS = 120_000


def hash_password(password: str) -> str:
    salt = secrets.token_hex(16)
    dk = hashlib.pbkdf2_hmac(
        "sha256", password.encode("utf-8"), salt.encode("utf-8"), _PBKDF2_ITERATIONS
    )
    return f"pbkdf2_sha256${_PBKDF2_ITERATIONS}${salt}${dk.hex()}"


def verify_password(password: str, stored_hash: str) -> bool:
    try:
        algo, iterations_str, salt, expected_hex = stored_hash.split("$", 3)
        if algo != "pbkdf2_sha256":
            return False
        dk = hashlib.pbkdf2_hmac(
            "sha256",
            password.encode("utf-8"),
            salt.encode("utf-8"),
            int(iterations_str),
        )
        return hmac.compare_digest(dk.hex(), expected_hex)
    except Exception:
        return False


def create_access_token(
    subject_id: str,
    role: str,
    extra_claims: Dict[str, Any] | None = None,
    expires_minutes: int | None = None,
) -> str:
    settings = get_settings()
    now = datetime.now(timezone.utc)
    ttl = expires_minutes if expires_minutes is not None else settings.jwt_expire_minutes
    payload: Dict[str, Any] = {
        "sub": subject_id,
        "role": role,
        "iat": int(now.timestamp()),
        "exp": int((now + timedelta(minutes=ttl)).timestamp()),
    }
    if extra_claims:
        payload.update(extra_claims)
    return jwt.encode(payload, settings.jwt_secret, algorithm=settings.jwt_algorithm)


def decode_access_token(token: str) -> Dict[str, Any]:
    settings = get_settings()
    try:
        return jwt.decode(
            token,
            settings.jwt_secret,
            algorithms=[settings.jwt_algorithm],
            options={"require": ["sub", "role", "exp"]},
        )
    except jwt.ExpiredSignatureError:
        raise AppError("TOKEN_EXPIRED", "Authentication token has expired", status_code=401)
    except jwt.InvalidTokenError:
        raise AppError("INVALID_TOKEN", "Invalid authentication token", status_code=401)


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sign_webhook_payload(secret: str, raw_body: bytes, timestamp: int | None = None) -> str:
    """Compute X-Signature header: t=<unix>,v1=<hex HMAC-SHA256(secret, '<t>.<raw>')>."""
    ts = int(time.time()) if timestamp is None else int(timestamp)
    signed_payload = f"{ts}.".encode("utf-8") + raw_body
    digest = hmac.new(secret.encode("utf-8"), signed_payload, hashlib.sha256).hexdigest()
    return f"t={ts},v1={digest}"


def parse_signature_header(header_value: str) -> Tuple[int, str]:
    parts: Dict[str, str] = {}
    for item in header_value.split(","):
        if "=" not in item:
            continue
        key, value = item.split("=", 1)
        parts[key.strip()] = value.strip()

    ts_str = parts.get("t")
    sig_v1 = parts.get("v1")
    if not ts_str or not sig_v1:
        raise AppError(
            "INVALID_WEBHOOK_SIGNATURE",
            "X-Signature header must contain both t=<unix_seconds> and v1=<hex_hmac>",
            status_code=401,
        )
    try:
        ts = int(ts_str)
    except ValueError:
        raise AppError(
            "INVALID_WEBHOOK_SIGNATURE",
            "X-Signature timestamp 't' must be a valid integer Unix timestamp",
            status_code=401,
        )
    return ts, sig_v1


def verify_webhook_signature(
    header_value: str | None,
    raw_body: bytes,
    secret: str | None = None,
    tolerance_seconds: int | None = None,
    now_ts: int | None = None,
) -> int:
    """Verify HMAC-SHA256 webhook signature and replay window."""
    if not header_value:
        raise AppError(
            "MISSING_WEBHOOK_SIGNATURE",
            "Missing required X-Signature header",
            status_code=401,
        )

    settings = get_settings()
    webhook_secret = secret if secret is not None else settings.payment_webhook_secret
    tolerance = tolerance_seconds if tolerance_seconds is not None else settings.webhook_tolerance_seconds
    current_ts = int(time.time()) if now_ts is None else int(now_ts)

    ts, sig_v1 = parse_signature_header(header_value)
    if abs(current_ts - ts) > tolerance:
        raise AppError(
            "WEBHOOK_TIMESTAMP_EXPIRED",
            "Webhook signature timestamp is outside the allowed tolerance window",
            status_code=401,
            details={"timestamp": ts, "tolerance_seconds": tolerance},
        )

    signed_payload = f"{ts}.".encode("utf-8") + raw_body
    expected_digest = hmac.new(
        webhook_secret.encode("utf-8"), signed_payload, hashlib.sha256
    ).hexdigest()

    if not hmac.compare_digest(sig_v1.lower(), expected_digest.lower()):
        raise AppError(
            "INVALID_WEBHOOK_SIGNATURE",
            "Webhook HMAC signature verification failed",
            status_code=401,
        )

    return ts
