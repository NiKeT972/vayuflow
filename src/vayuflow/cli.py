"""``vayuflow`` command line. Works the same from PowerShell, bash, Make and CI.

vayuflow db migrate
vayuflow ingest [--hour 2026-12-15T06:00Z] [--sources cpcb,openaq,open_meteo]
vayuflow dbt build [any dbt args]   (credentials from .env)
vayuflow silver [--start 2026-12-15T00:00Z] [--end 2026-12-15T06:00Z] [--engine pandas|spark]
"""

from __future__ import annotations

import argparse
import sys
from datetime import UTC, datetime

from vayuflow.config import get_settings
from vayuflow.ingest.base import floor_hour, utc_now
from vayuflow.logs import configure_logging, get_logger

log = get_logger("cli")


def _parse_hour(raw: str | None) -> datetime:
    if not raw:
        return floor_hour(utc_now())
    ts = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=UTC)  # CLI convenience: bare times are UTC
    return floor_hour(ts)


def cmd_migrate(_: argparse.Namespace) -> int:
    from vayuflow.storage import postgres

    s = get_settings()
    with postgres.connect(s.postgres_dsn) as conn:
        postgres.migrate(conn)
    return 0


def cmd_ingest(args: argparse.Namespace) -> int:
    from vayuflow.ingest.http import make_client
    from vayuflow.ingest.registry import CONTRACTS, build_sources
    from vayuflow.ingest.runner import run_ingest
    from vayuflow.storage import mongo, postgres
    from vayuflow.storage.lake import LakeWriter

    s = get_settings()
    names = [x.strip() for x in args.sources.split(",")] if args.sources else None
    sources, skipped = build_sources(s, names)
    if not sources:
        log.error("ingest.no_sources", skipped=skipped)
        return 2

    with postgres.connect(s.postgres_dsn) as conn, make_client() as client:
        result = run_ingest(
            target_hour=_parse_hour(args.hour),
            sources=sources,
            contracts=CONTRACTS,
            client=client,
            mongo=mongo.MongoSink(mongo.connect(s.mongo_uri.get_secret_value(), s.mongo_db)),
            lake=LakeWriter(s.lake_root),
            ops=postgres.OpsStore(conn),
        )
    return {"success": 0, "partial": 0}.get(result.status, 1)


def cmd_silver(args: argparse.Namespace) -> int:
    from datetime import timedelta

    from vayuflow.storage import postgres
    from vayuflow.transform.base import get_engine
    from vayuflow.transform.silver_job import run_silver

    s = get_settings()
    end = _parse_hour(args.end) + timedelta(hours=1)  # --end is inclusive; default = now
    start = _parse_hour(args.start) if args.start else end - timedelta(hours=3)
    names = [x.strip() for x in args.sources.split(",")] if args.sources else None
    with postgres.connect(s.postgres_dsn) as conn:
        result = run_silver(
            conn=conn, lake_root=s.lake_root, start=start, end=end,
            engine=get_engine(args.engine or s.silver_engine), sources=names,
        )  # fmt: skip
    return 0 if result.status == "success" else 1


def cmd_dbt(args: argparse.Namespace) -> int:
    from vayuflow.transform.dbt_runner import dbt_env, run_dbt

    s = get_settings()
    env = dbt_env(s.postgres_host, s.postgres_port, s.postgres_user,
                  s.postgres_password.get_secret_value(), s.postgres_db)  # fmt: skip
    return 0 if run_dbt(args.dbt_args or ["build"], env) else 1


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="vayuflow")
    sub = ap.add_subparsers(dest="cmd", required=True)

    db = sub.add_parser("db", help="database admin")
    dbsub = db.add_subparsers(dest="db_cmd", required=True)
    dbsub.add_parser("migrate", help="apply sql/ddl/*.sql (idempotent)").set_defaults(
        func=cmd_migrate
    )

    ing = sub.add_parser("ingest", help="land one hour from every source in bronze")
    ing.add_argument("--hour", help="logical UTC hour (ISO 8601); default = current hour")
    ing.add_argument("--sources", help="comma list; default all with keys configured")
    ing.set_defaults(func=cmd_ingest)

    sil = sub.add_parser("silver", help="bronze -> silver for a window of target hours")
    sil.add_argument("--start", help="first target hour, UTC (default: end - 3 h)")
    sil.add_argument("--end", help="last target hour, inclusive, UTC (default: current hour)")
    sil.add_argument("--engine", choices=["pandas", "spark"], help="default: SILVER_ENGINE")
    sil.add_argument("--sources", help="comma list; default all")
    sil.set_defaults(func=cmd_silver)

    dbt = sub.add_parser("dbt", help="run dbt with credentials from .env (default: build)")
    dbt.add_argument("dbt_args", nargs=argparse.REMAINDER)
    dbt.set_defaults(func=cmd_dbt)

    args = ap.parse_args(argv)
    s = get_settings()
    configure_logging(s.log_level, s.secret_values())
    return int(args.func(args))


if __name__ == "__main__":
    sys.exit(main())
