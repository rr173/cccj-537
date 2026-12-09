#!/usr/bin/env python3
"""Thin entry shim for the online tenant quota migration CLI.

Equivalent to:  PYTHONPATH=<this-dir>:<repo-root> python3 -m qm.migration.cli "$@"
"""

from __future__ import annotations

import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(HERE)
for path in (HERE, REPO_ROOT):
    if path not in sys.path:
        sys.path.insert(0, path)

from qm.migration.cli import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
