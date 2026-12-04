#!/usr/bin/env python3 -I
"""One-command test runner for snaprepo.

Usage:  python3 -I run_tests.py
(or:    ./run_tests.py)

Runs the whole suite in a single process with a readable per-class
summary and a final timing line. Target wall time is well under 80 s on
a normal laptop; no external service is required.
"""

import os
import sys
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

from tests import (  # noqa: E402
    test_concurrency,
    test_corruption,
    test_crash,
    test_edge_cases,
    test_migration,
    test_normal,
    test_switch_handover,
)


def build_suite():
    loader = unittest.TestLoader()
    suite = unittest.TestSuite()
    for module in (test_normal, test_corruption, test_edge_cases,
                   test_concurrency, test_migration, test_crash,
                   test_switch_handover):
        suite.addTests(loader.loadTestsFromModule(module))
    return suite


def main():
    runner = unittest.TextTestRunner(verbosity=2, resultclass=unittest.TextTestResult)
    start = time.monotonic()
    result = runner.run(build_suite())
    elapsed = time.monotonic() - start
    print("-" * 70)
    print(f"tests run     : {result.testsRun}")
    print(f"failures      : {len(result.failures)}")
    print(f"errors        : {len(result.errors)}")
    print(f"elapsed       : {elapsed:.1f} s")
    if result.wasSuccessful():
        print("RESULT        : ALL GREEN")
        return 0
    print("RESULT        : FAILED")
    return 1


if __name__ == "__main__":
    sys.exit(main())
