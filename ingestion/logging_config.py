"""Structured logging utilities (JSON and text) with log rotation."""

from __future__ import annotations

import json
import logging
import re
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any

DEFAULT_LOG_MAX_BYTES = 10 * 1024 * 1024  # 10 MiB
DEFAULT_LOG_BACKUP_COUNT = 5

_SENSITIVE_KEYS: frozenset[str] = frozenset(
    {
        "password",
        "passwd",
        "secret",
        "token",
        "api_key",
        "apikey",
        "access_key",
        "secret_key",
        "aws_access_key_id",
        "aws_secret_access_key",
        "aws_session_token",
        "authorization",
        "webhook_url",
        "fernet_key",
    }
)
_URI_CREDS_RE = re.compile(r"([a-zA-Z][a-zA-Z0-9+.-]*://[^:\s/@]+:)([^@\s]+)(@)")
_QUERY_SECRET_RE = re.compile(
    r"([?&](?:apikey|api_key|token|password|secret|access_token)=)([^&\s]+)",
    re.IGNORECASE,
)
_AWS_KEY_RE = re.compile(r"\b(AKIA|ASIA)[0-9A-Z]{16}\b")


def redact_sensitive_text(text: str) -> str:
    """Mask embedded credentials, tokens, and AWS key IDs in log strings."""
    cleaned = _URI_CREDS_RE.sub(r"\1***\3", str(text))
    cleaned = _QUERY_SECRET_RE.sub(r"\1***", cleaned)
    cleaned = _AWS_KEY_RE.sub(r"\1****************", cleaned)
    return cleaned


def _redact_structured_fields(fields: dict[str, Any]) -> dict[str, Any]:
    sanitized: dict[str, Any] = {}
    for key, val in fields.items():
        if val is None:
            continue
        if key.strip().lower() in _SENSITIVE_KEYS:
            sanitized[key] = "***"
        elif isinstance(val, str):
            sanitized[key] = redact_sensitive_text(val)
        else:
            sanitized[key] = val
    return sanitized


class JsonLogFormatter(logging.Formatter):
    """Emit single-line JSON log records including optional structured fields."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(record.created, tz=timezone.utc).strftime(
                "%Y-%m-%dT%H:%M:%SZ"
            ),
            "level": record.levelname,
            "logger": record.name,
            "message": redact_sensitive_text(record.getMessage()),
        }
        extra_fields = getattr(record, "structured_fields", None)
        if isinstance(extra_fields, dict) and extra_fields:
            payload.update(_redact_structured_fields(extra_fields))
        if record.exc_info:
            payload["exception"] = redact_sensitive_text(self.formatException(record.exc_info))
        return json.dumps(payload, ensure_ascii=False, default=str)


class StructuredTextFormatter(logging.Formatter):
    """Human-readable formatter that appends structured key=value context pairs."""

    def format(self, record: logging.LogRecord) -> str:
        base = redact_sensitive_text(super().format(record))
        extra_fields = getattr(record, "structured_fields", None)
        if isinstance(extra_fields, dict) and extra_fields:
            cleaned = _redact_structured_fields(extra_fields)
            kv_pairs = " ".join(f"{key}={val}" for key, val in cleaned.items())
            if kv_pairs:
                return f"{base} | {kv_pairs}"
        return base


def _build_formatter(log_format: str) -> logging.Formatter:
    fmt = log_format.strip().lower()
    if fmt == "json":
        return JsonLogFormatter()
    return StructuredTextFormatter(
        "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%SZ",
    )


def configure_logging(
    log_dir: Path | str | None = None,
    level: str | None = None,
    *,
    log_format: str | None = None,
    max_bytes: int = DEFAULT_LOG_MAX_BYTES,
    backup_count: int = DEFAULT_LOG_BACKUP_COUNT,
) -> None:
    """Configure console and rotating file logging idempotently."""
    import os

    resolved_level = (level or os.getenv("LOG_LEVEL", "INFO")).strip().upper()
    resolved_dir = Path(log_dir or os.getenv("LOG_DIR", "logs"))
    resolved_format = (log_format or os.getenv("LOG_FORMAT", "text")).strip().lower()
    resolved_dir.mkdir(parents=True, exist_ok=True)
    log_file = resolved_dir / "dataflow.log"

    root_logger = logging.getLogger()
    root_logger.setLevel(getattr(logging, resolved_level, logging.INFO))
    formatter = _build_formatter(resolved_format)

    stream_handler = next(
        (
            h
            for h in root_logger.handlers
            if isinstance(h, logging.StreamHandler) and not isinstance(h, logging.FileHandler)
        ),
        None,
    )
    if stream_handler is None:
        stream_handler = logging.StreamHandler()
        root_logger.addHandler(stream_handler)
    stream_handler.setFormatter(formatter)

    target_resolved = str(log_file.resolve())
    file_handler = next(
        (
            h
            for h in root_logger.handlers
            if isinstance(h, logging.FileHandler)
            and str(Path(h.baseFilename).resolve()) == target_resolved
        ),
        None,
    )
    if file_handler is None:
        file_handler = RotatingFileHandler(
            log_file,
            maxBytes=max_bytes,
            backupCount=backup_count,
            encoding="utf-8",
        )
        root_logger.addHandler(file_handler)
    file_handler.setFormatter(formatter)


def log_structured_event(
    log: logging.Logger,
    level: int,
    event: str,
    message: str,
    *,
    exc_info: bool = False,
    **fields: Any,
) -> None:
    """Emit a log message enriched with consistent structured key-value context."""
    structured = {"event": event, **{k: v for k, v in fields.items() if v is not None}}
    log.log(level, message, extra={"structured_fields": structured}, exc_info=exc_info)
