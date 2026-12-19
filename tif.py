"""Entry point: ``python tif.py <command>`` (see src/factory/cli.py)."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))

from factory.cli import main  # noqa: E402

if __name__ == "__main__":
    sys.exit(main())
