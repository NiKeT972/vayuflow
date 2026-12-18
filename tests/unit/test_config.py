"""Settings for the hosted run: DATABASE_URL, blank Mongo, retention."""

import pytest

from vayuflow.config import Settings
from vayuflow.storage.mongo import NullSink, make_sink


def _settings(**kw):
    return Settings(_env_file=None, **kw)


def test_database_url_fills_the_postgres_fields():
    s = _settings(database_url="postgresql://neo%40n:p%2Fw@ep-x.aws.neon.tech/vf?sslmode=require")
    assert (s.postgres_host, s.postgres_port, s.postgres_db) == ("ep-x.aws.neon.tech", 5432, "vf")
    assert s.postgres_user == "neo@n"
    assert s.postgres_password.get_secret_value() == "p/w"
    assert "sslmode=require" in s.postgres_dsn


def test_database_url_defaults_to_tls():
    assert _settings(database_url="postgres://u:p@h:6543/d").postgres_sslmode == "require"


def test_blank_database_url_keeps_the_postgres_fields():
    s = _settings(database_url="", postgres_host="localhost", postgres_port=5433)
    assert (s.postgres_host, s.postgres_port, s.postgres_sslmode) == ("localhost", 5433, "prefer")


def test_rejects_a_non_postgres_url():
    with pytest.raises(ValueError):
        _settings(database_url="mysql://u:p@h/d")


def test_blank_mongo_uri_means_lake_only_bronze():
    s = _settings(mongo_uri="")
    sink = make_sink(s.mongo_uri, s.mongo_db)
    assert isinstance(sink, NullSink)
    assert sink.count("openaq") == 0
