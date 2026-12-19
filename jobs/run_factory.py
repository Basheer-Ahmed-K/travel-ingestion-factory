"""Databricks job entry point: runs the factory on serverless compute through spark.sql (SparkExecutor).

Job parameters are passed through to the CLI, e.g. ``run --mode daily --as-of 2026-12-18T06:00:00``.
"""
import os
import sys
from pathlib import Path

# Serverless Python script tasks exec() this file, so __file__ may be undefined; fall back to argv[0] / cwd.
_script = globals().get("__file__") or (sys.argv[0] if sys.argv and sys.argv[0].endswith(".py") else "")
_candidates = [Path(_script).resolve().parents[1]] if _script else []
_candidates += [Path(os.getcwd()), Path(os.getcwd()).parent]
ROOT = next((p for p in _candidates if (p / "src" / "factory").is_dir()), _candidates[0])
sys.path.insert(0, str(ROOT / "src"))

from factory.cli import main  # noqa: E402

args = [a for a in sys.argv[1:]]
rc = main(["--executor", "spark", *args])
if rc:
    raise SystemExit(rc)
