"""run_native_tests.py <module>...: the native tests of CI. Red also when a module runs nothing."""

import sys
import unittest

failed = []
for name in sys.argv[1:]:
    result = unittest.TextTestRunner(verbosity=1).run(unittest.defaultTestLoader.loadTestsFromName(name))
    ran = result.testsRun - len(result.skipped)
    print(f"{name}: {ran} ran, {len(result.skipped)} skipped, successful={result.wasSuccessful()}", flush=True)
    if ran == 0 or not result.wasSuccessful():
        failed.append(name)
if failed or len(sys.argv) == 1:
    sys.exit(f"native tests failed or ran nothing: {' '.join(failed) or 'no module named'}")
