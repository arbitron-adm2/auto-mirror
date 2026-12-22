"""
Точка входа CLI Auto-Mirror.
"""

import sys

from auto_mirror.cli import main


def cli() -> None:
    """Синхронная точка входа для console_scripts."""
    raise SystemExit(main())


if __name__ == "__main__":
    cli()
