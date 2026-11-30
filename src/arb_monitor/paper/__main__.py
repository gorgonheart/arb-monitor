"""Module entrypoint for `python -m arb_monitor.paper`."""

from __future__ import annotations

import sys

from arb_monitor.paper.cli import main

if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
