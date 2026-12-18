"""``vayuflow`` command line. Works the same from PowerShell, bash, Make and CI.

vayuflow db migrate
vayuflow ingest [--hour 2026-12-15T06:00Z] [--sources cpcb,openaq,open_meteo]
vayuflow run hourly|daily [--hour ...]       (Prefect flow, one run now)
vayuflow backfill --start 2026-11-01 --end 2026-11-30 [--chunk-hours 720]
vayuflow serve                               (schedules: hourly, daily; backfill on demand)
vayuflow dbt build [any dbt args]   (credentials from .env)
vayuflow silver [--start 2026-12-15T00:00Z] [--end 2026-12-15T06:00Z] [--engine pandas|spark]
vayuflow stream init|alerts|replay|lag      (Kafka; needs KAFKA_BOOTSTRAP)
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
    from vayuflow.streaming.kafka import make_publisher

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
            mongo=mongo.make_sink(s.mongo_uri, s.mongo_db),
            lake=LakeWriter(s.lake_root),
            ops=postgres.OpsStore(conn),
            publisher=make_publisher(s),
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
                  s.postgres_password.get_secret_value(), s.postgres_db,
                      s.postgres_sslmode)  # fmt: skip
    return 0 if run_dbt(args.dbt_args or ["build"], env) else 1


def cmd_bench(args: argparse.Namespace) -> int:
    from vayuflow.bench import run_bench
    from vayuflow.transform.dbt_runner import dbt_env

    s = get_settings()
    env = None
    if args.dbt:
        env = dbt_env(s.postgres_host, s.postgres_port, s.postgres_user,
                      s.postgres_password.get_secret_value(), s.postgres_db,
                      s.postgres_sslmode)  # fmt: skip
    out = run_bench(s.postgres_dsn, args.label, args.repeats, env)
    log.info("bench.written", path=str(out))
    return 0


def cmd_bench_engines(args: argparse.Namespace) -> int:
    """pandas vs Spark on the real lake, one engine per process (run in the spark container)."""
    import time

    from vayuflow import bench_engines
    from vayuflow.storage import postgres

    if args.compare:
        result = bench_engines.compare_runs(args.out, args.work_dir)
        return 0 if all(not v for v in result["agreement"].values()) else 1

    s = get_settings()
    t = time.perf_counter()
    if args.engines == "spark":
        from vayuflow.transform.silver_spark import SparkEngine

        engine: object = SparkEngine()
    elif args.engines == "pandas":
        from vayuflow.transform.silver_pandas import PandasEngine

        engine = PandasEngine()
    else:
        raise SystemExit("--engines must be pandas or spark (one per process)")
    startup = round(time.perf_counter() - t, 2)
    end = _parse_hour(args.end) if args.end else floor_hour(utc_now()).replace(hour=0)
    days = [int(d) for d in args.days.split(",")]
    with postgres.connect(s.postgres_dsn) as conn:
        bench_engines.run(conn, s.lake_root, days, args.engines, engine,  # type: ignore[arg-type]
                          end=end, out_dir=args.out, work_dir=args.work_dir,
                          startup_s=startup)  # fmt: skip
        conn.rollback()  # read-only: nothing to keep
    return 0


def cmd_bench_compare(args: argparse.Namespace) -> int:
    from vayuflow.bench import compare

    sys.stdout.write(compare(args.a, args.b) + "\n")
    return 0


def cmd_status_export(args: argparse.Namespace) -> int:
    from vayuflow import status
    from vayuflow.storage import postgres

    s = get_settings()
    with postgres.connect(s.postgres_dsn) as conn:
        status.export_status(conn)
    if args.deploy:
        if not s.vercel_token:
            log.error("status.deploy_skipped", reason="VERCEL_TOKEN is not set in .env")
            return 1
        return 0 if status.deploy(s.vercel_token.get_secret_value()) else 1
    return 0


def _kafka() -> tuple[str, str]:
    s = get_settings()
    if not s.kafka_bootstrap:
        raise SystemExit(
            "KAFKA_BOOTSTRAP is not set (e.g. localhost:9092 with --profile streaming)"
        )
    return s.kafka_bootstrap, s.kafka_topic_prefix


def cmd_stream_init(_: argparse.Namespace) -> int:
    from vayuflow.streaming.kafka import ensure_topics

    ensure_topics(*_kafka())
    return 0


def cmd_stream_alerts(_: argparse.Namespace) -> int:
    """Long-running: spike alerts from the page topic. Stops cleanly on Ctrl+C / SIGTERM."""
    import signal

    from vayuflow.ops.alerts import Alerter
    from vayuflow.storage import postgres
    from vayuflow.streaming import kafka
    from vayuflow.streaming.handlers import SpikeAlerts, station_names

    bootstrap, prefix = _kafka()
    s = get_settings()
    stop = {"now": False}
    signal.signal(signal.SIGTERM, lambda *_: stop.update(now=True))
    group = "spike-alerts"
    consumer = kafka.make_consumer(bootstrap, group, from_beginning=False)
    consumer.subscribe([kafka.pages_topic(prefix)])
    token = s.telegram_bot_token.get_secret_value() if s.telegram_bot_token else None
    try:
        with postgres.connect(s.postgres_dsn) as conn:
            conn.autocommit = True  # each alert row is its own write
            handler = SpikeAlerts(Alerter(conn, token, s.telegram_chat_id),
                                  station_names=station_names(conn))  # fmt: skip
            log.info("stream.alerts_started", group=group)
            stats = kafka.consume(consumer, handler, dlq=kafka.make_dlq_producer(bootstrap),
                                  dlq_topic_name=kafka.dlq_topic(prefix), group=group,
                                  should_stop=lambda: stop["now"])  # fmt: skip
    except KeyboardInterrupt:
        stats = None
    finally:
        consumer.close()  # leaves the group cleanly; committed offsets are kept
    log.info("stream.alerts_stopped", **(vars(stats) if stats else {}))
    return 0


def cmd_stream_replay(args: argparse.Namespace) -> int:
    """Rebuild a bronze lake from the compacted topic, without calling any API."""
    import uuid

    from vayuflow.streaming import kafka
    from vayuflow.streaming.handlers import Replayer

    bootstrap, prefix = _kafka()
    group = f"replay-{uuid.uuid4().hex[:8]}"  # a fresh group always starts at offset 0
    consumer = kafka.make_consumer(bootstrap, group, from_beginning=True, eof=True)
    consumer.subscribe([kafka.pages_topic(prefix)])
    handler = Replayer(args.lake_root)
    try:
        stats = kafka.consume(consumer, handler, dlq=kafka.make_dlq_producer(bootstrap),
                              dlq_topic_name=kafka.dlq_topic(prefix), group=group,
                              stop_at_end=True)  # fmt: skip
    finally:
        consumer.close()
    log.info("stream.replay_done", group=group, lake_root=args.lake_root, pages=handler.pages,
             records=handler.records, source_hours=len(handler.hours),
             dead_lettered=stats.dead_lettered)  # fmt: skip
    return 0 if not stats.dead_lettered else 1


def cmd_stream_lag(_: argparse.Namespace) -> int:
    from vayuflow.streaming.kafka import lag

    rows = lag(*_kafka(), ["spike-alerts"])
    for r in rows:
        log.info("stream.lag", **r)
    return 0


def _prefect_env() -> None:
    import os

    url = get_settings().prefect_api_url
    if os.environ.get("PREFECT_API_URL") == "":  # hosted run: no server, Prefect runs in-process
        del os.environ["PREFECT_API_URL"]
    if url and "PREFECT_API_URL" not in os.environ:
        os.environ["PREFECT_API_URL"] = url


def cmd_run(args: argparse.Namespace) -> int:
    _prefect_env()
    from vayuflow.flows import prefect_flows as pf

    names = [x.strip() for x in args.sources.split(",")] if args.sources else None
    if args.flow == "hourly":
        status = pf.hourly_pipeline(target_hour=args.hour, sources=names)
        return 0 if status in ("success", "partial") else 1
    pf.daily_rollup()
    return 0


def cmd_backfill(args: argparse.Namespace) -> int:
    _prefect_env()
    from vayuflow.flows import prefect_flows as pf

    names = [x.strip() for x in args.sources.split(",")] if args.sources else None
    end = _parse_hour(args.end)
    if len(args.end) == 10:  # a bare date means "through the end of that day"
        from datetime import timedelta

        end += timedelta(days=1)
    pf.backfill(start=_parse_hour(args.start).isoformat(), end=end.isoformat(),
                chunk_hours=args.chunk_hours, sources=names)  # fmt: skip
    return 0


def cmd_serve(_: argparse.Namespace) -> int:
    _prefect_env()
    from vayuflow.flows.prefect_flows import serve

    serve()
    return 0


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

    run = sub.add_parser("run", help="run a Prefect flow once, now")
    run.add_argument("flow", choices=["hourly", "daily"])
    run.add_argument("--hour", help="hourly: logical UTC hour; default current hour")
    run.add_argument("--sources", help="comma list; default all configured")
    run.set_defaults(func=cmd_run)

    bf = sub.add_parser("backfill", help="reprocess a date range from source history")
    bf.add_argument("--start", required=True, help="UTC date or hour, e.g. 2026-11-01")
    bf.add_argument("--end", required=True, help="UTC date (inclusive) or hour (exclusive)")
    bf.add_argument("--chunk-hours", type=int, default=720)  # 30 d: 1 OpenAQ page per sensor
    bf.add_argument("--sources", help="default: openaq,open_meteo")
    bf.set_defaults(func=cmd_backfill)

    sub.add_parser("serve", help="serve Prefect deployments with schedules").set_defaults(
        func=cmd_serve
    )

    bn = sub.add_parser("bench", help="time the sql/bench workload; write docs/perf/<label>.json")
    bn.add_argument("--label", required=True)
    bn.add_argument("--repeats", type=int, default=7)
    bn.add_argument("--dbt", action="store_true", help="also time the hourly dbt build path")
    bn.set_defaults(func=cmd_bench)
    bc = sub.add_parser("bench-compare", help="markdown table comparing two bench labels")
    bc.add_argument("a")
    bc.add_argument("b")
    bc.set_defaults(func=cmd_bench_compare)

    be = sub.add_parser("bench-engines", help="silver transform: pandas vs Spark, real lake")
    be.add_argument("--days", default="1,7,30,90", help="window sizes, ending at --end")
    be.add_argument("--engines", default="pandas", help="pandas or spark (one per process)")
    be.add_argument("--compare", action="store_true", help="compare the saved outputs")
    be.add_argument("--work-dir", default="data/bench", help="where each run's output is saved")
    be.add_argument("--end", help="window end (UTC hour); default today 00:00 UTC")
    be.add_argument("--out", default="docs/perf")
    be.set_defaults(func=cmd_bench_engines)

    se = sub.add_parser("status-export", help="write status-page/public/status.json")
    se.add_argument("--deploy", action="store_true", help="then deploy to Vercel (VERCEL_TOKEN)")
    se.set_defaults(func=cmd_status_export)

    st = sub.add_parser("stream", help="Kafka streaming path (--profile streaming)")
    stsub = st.add_subparsers(dest="stream_cmd", required=True)
    stsub.add_parser("init", help="create the topics (idempotent)").set_defaults(
        func=cmd_stream_init
    )
    stsub.add_parser("alerts", help="run the spike-alert consumer").set_defaults(
        func=cmd_stream_alerts
    )
    rp = stsub.add_parser("replay", help="rebuild a bronze lake from the topic")
    rp.add_argument(
        "--lake-root",
        default="data/replay/lake",
        help="where to write (default keeps the live lake untouched)",
    )
    rp.set_defaults(func=cmd_stream_replay)
    stsub.add_parser("lag", help="consumer lag per partition").set_defaults(func=cmd_stream_lag)

    dbt = sub.add_parser("dbt", help="run dbt with credentials from .env (default: build)")
    dbt.add_argument("dbt_args", nargs=argparse.REMAINDER)
    dbt.set_defaults(func=cmd_dbt)

    args = ap.parse_args(argv)
    s = get_settings()
    configure_logging(s.log_level, s.secret_values())
    return int(args.func(args))


if __name__ == "__main__":
    sys.exit(main())
