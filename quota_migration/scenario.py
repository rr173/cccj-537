#!/usr/bin/env python3
"""Thin entry shim for the end-to-end scenario driver: python3 scenario.py [args]."""

from __future__ import annotations

import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(HERE)
for path in (HERE, REPO_ROOT):
    if path not in sys.path:
        sys.path.insert(0, path)

from qm.verifier.scenario import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
