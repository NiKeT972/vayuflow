"""Telegram alerts with a cooldown, logged in ops.alerts.

Without TELEGRAM_BOT_TOKEN/TELEGRAM_CHAT_ID an alert is still recorded and logged, just not
delivered, so the pipeline behaves the same with or without a bot. The bot token is part of
the Telegram URL: httpx's request logging is silenced and errors are redacted before they
are stored or logged.
"""

from __future__ import annotations

import logging
from datetime import timedelta
from typing import Any

import httpx
import psycopg

from vayuflow.logs import get_logger, redact_text

log = get_logger(__name__)
logging.getLogger("httpx").setLevel(logging.WARNING)  # would log the URL, i.e. the token

TELEGRAM_URL = "https://api.telegram.org/bot{token}/sendMessage"
ICON = {"info": "ℹ️", "warn": "⚠️", "critical": "🚨"}  # noqa: RUF001


class Alerter:
    def __init__(
        self,
        conn: psycopg.Connection[Any] | None,  # None when Postgres is what's down
        token: str | None,
        chat_id: str | None,
        *,
        client: httpx.Client | None = None,
        cooldown: timedelta = timedelta(hours=1),
    ) -> None:
        self.conn = conn
        self.token = token
        self.chat_id = chat_id
        self.client = client
        self.cooldown = cooldown

    def _recent(self, key: str, cooldown: timedelta) -> bool:
        if self.conn is None or cooldown <= timedelta(0):
            return False
        row = self.conn.execute(
            """SELECT 1 FROM ops.alerts WHERE alert_key = %s AND delivered
                 AND raised_at > now() - %s LIMIT 1""",
            (key, cooldown),
        ).fetchone()
        return row is not None

    def send(
        self,
        key: str,
        severity: str,
        text: str,
        *,
        run_id: str | None = None,
        cooldown: timedelta | None = None,
    ) -> bool:
        """Raise an alert. Returns True if it was delivered to Telegram."""
        message = f"{ICON.get(severity, '')} VayuFlow [{severity}] {text}"[:4000]
        if self._recent(key, cooldown or self.cooldown):
            self._log_row(key, severity, message, run_id, delivered=False, suppressed=True)
            log.info("alert.suppressed", key=key)
            return False
        delivered, error = False, None
        if not (self.token and self.chat_id):
            error = "telegram not configured"
        else:
            try:
                client = self.client or httpx.Client(timeout=10)
                r = client.post(
                    TELEGRAM_URL.format(token=self.token),
                    json={"chat_id": self.chat_id, "text": message,
                          "disable_web_page_preview": True},
                )  # fmt: skip
                delivered = r.status_code == 200
                if not delivered:
                    error = f"telegram HTTP {r.status_code}: {r.text[:200]}"
            except httpx.HTTPError as exc:
                error = f"{type(exc).__name__}: {exc}"
        if error:
            error = redact_text(error, [self.token] if self.token else [])
        self._log_row(key, severity, message, run_id, delivered=delivered, error=error)
        (log.warning if severity != "info" else log.info)(
            "alert.raised", key=key, severity=severity, delivered=delivered, text=text[:300],
            **({"error": error} if error else {}),
        )  # fmt: skip
        return delivered

    def _log_row(
        self,
        key: str,
        severity: str,
        message: str,
        run_id: str | None,
        *,
        delivered: bool,
        suppressed: bool = False,
        error: str | None = None,
    ) -> None:
        if self.conn is None:
            return
        try:
            self.conn.execute(
                """INSERT INTO ops.alerts
                     (alert_key, severity, message, run_id, delivered, suppressed, error)
                   VALUES (%s, %s, %s, %s, %s, %s, %s)""",
                (key, severity, message, run_id, delivered, suppressed, error),
            )
        except psycopg.Error:  # Postgres may be the thing that's down; still log the alert
            log.exception("alert.log_failed", key=key)
