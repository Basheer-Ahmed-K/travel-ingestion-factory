"""Databricks job entry point: runs the factory on serverless compute through spark.sql (SparkExecutor).

Job parameters are passed through to the CLI, e.g. ``run --mode daily --as-of 2026-12-18T06:00:00``.
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from factory.cli import main  # noqa: E402

if __name__ == "__main__":
    rc = main(["--executor", "spark", *sys.argv[1:]])
    if rc:
        raise SystemExit(rc)
