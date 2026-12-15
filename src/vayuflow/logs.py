"""Structured JSON logging with secret redaction.

Every log line is one JSON object. Any configured secret value, and any query
parameter or header that looks like a credential, is masked before it is written.
"""

from __future__ import annotations

import logging
import re
import sys
from collections.abc import Iterable, MutableMapping
from typing import Any

import structlog

_SENSITIVE_KEYS = re.compile(r"(api[-_]?key|token|secret|password|authorization)", re.I)
_SENSITIVE_QUERY = re.compile(r"((?:api[-_]?key|token|secret|password)=)[^&\s\"']+", re.I)
MASK = "***"


def redact_text(text: str, secrets: Iterable[str] = ()) -> str:
    text = _SENSITIVE_QUERY.sub(rf"\1{MASK}", text)
    for s in secrets:
        if s:
            text = text.replace(s, MASK)
    return text


def _redact(obj: Any, secrets: tuple[str, ...]) -> Any:
    if isinstance(obj, str):
        return redact_text(obj, secrets)
    if isinstance(obj, dict):
        return {
            k: (MASK if isinstance(k, str) and _SENSITIVE_KEYS.search(k) else _redact(v, secrets))
            for k, v in obj.items()
        }
    if isinstance(obj, list | tuple):
        return type(obj)(_redact(v, secrets) for v in obj)
    return obj


class _Redactor:
    def __init__(self, secrets: Iterable[str]) -> None:
        self.secrets = tuple(secrets)

    def __call__(
        self, _logger: Any, _method: str, event_dict: MutableMapping[str, Any]
    ) -> MutableMapping[str, Any]:
        return _redact(dict(event_dict), self.secrets)


def configure_logging(level: str = "INFO", secrets: Iterable[str] = ()) -> None:
    logging.basicConfig(format="%(message)s", stream=sys.stderr, level=level.upper())
    # httpx logs full request URLs at INFO; data.gov.in puts the key in the query string.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            structlog.processors.format_exc_info,
            _Redactor(secrets),
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(logging.getLevelName(level.upper())),
        logger_factory=structlog.PrintLoggerFactory(file=sys.stderr),
        cache_logger_on_first_use=True,
    )


def get_logger(name: str) -> structlog.stdlib.BoundLogger:
    return structlog.get_logger(name)
