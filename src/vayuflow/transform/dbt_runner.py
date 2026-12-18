"""Run dbt in-process with connection settings taken from .env.

dbt reads credentials from environment variables (see dbt/vayuflow_dbt/profiles.yml). This
fills them from :class:`Settings`, so secrets stay in .env and the password goes through
``DBT_ENV_SECRET_*``, which dbt masks in its logs.
"""

from __future__ import annotations

import os
from collections.abc import Mapping, Sequence
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parents[3] / "dbt" / "vayuflow_dbt"


def dbt_env(
    host: str, port: int, user: str, password: str, dbname: str, sslmode: str = "prefer"
) -> dict[str, str]:
    return {
        "POSTGRES_SSLMODE": sslmode,
        "POSTGRES_HOST": host,
        "POSTGRES_PORT": str(port),
        "POSTGRES_USER": user,
        "DBT_ENV_SECRET_POSTGRES_PASSWORD": password,
        "POSTGRES_DB": dbname,
    }


def run_dbt(args: Sequence[str], env: Mapping[str, str], project_dir: Path = PROJECT_DIR) -> bool:
    """``run_dbt(["build"], env)`` -> True on success. Extra flags pass straight through."""
    from dbt.cli.main import dbtRunner

    os.environ.update(env)
    argv = [*args, "--project-dir", str(project_dir), "--profiles-dir", str(project_dir)]
    res = dbtRunner().invoke(argv)
    return bool(res.success)
