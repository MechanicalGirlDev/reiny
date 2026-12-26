"""run_native_tests.py <module>...: the native tests of CI. Red also when a module runs nothing or skips anything."""

import sys
import unittest

failed = []
for name in sys.argv[1:]:
    result = unittest.TextTestRunner(verbosity=1).run(unittest.defaultTestLoader.loadTestsFromName(name))
    # A skipped class counts no test as run, so `testsRun - skipped` can be negative.
    skipped = len(result.skipped)
    print(f"{name}: {result.testsRun} run, {skipped} skipped, successful={result.wasSuccessful()}", flush=True)
    if result.testsRun == 0 or skipped or not result.wasSuccessful():
        failed.append(name)
if failed or len(sys.argv) == 1:
    sys.exit(f"native tests failed, skipped or ran nothing: {' '.join(failed) or 'no module named'}")
