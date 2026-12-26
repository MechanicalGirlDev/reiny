"""A native library that predates steps or jobs: importing it works, and opting in says so."""

from pathlib import Path
import re
import subprocess
import tempfile
import unittest

import reiny_component as base
from reiny_component import jobs, steps

PACKAGE = Path(base.__file__).resolve().parent


def symbols(module, opening):
    """The names the bindings bind in `module`, so that a new one is in the stand-in as well."""
    return re.findall(rf'^\s+"(\w+)": {opening}', (PACKAGE / module).read_text(), re.MULTILINE)


def old_library(directory, name, with_steps):
    """Build a library with the service ABI, with or without steps, and never with jobs."""
    answered = {
        "abi_version": "uint32_t reiny_exec_abi_version(void) { return 1; }",
        "registry_new": "int32_t reiny_exec_registry_new(uint64_t *out) { *out = 1; return 0; }",
        "release": "int32_t reiny_exec_release(uint64_t handle) { (void)handle; return 0; }",
    }
    service = symbols("_library.py", r"\(C\.")
    assert set(answered) < set(service), service
    lines = ["#include <stdint.h>", *answered.values()]
    lines += [f"int32_t reiny_exec_{n}(void) {{ return -1; }}" for n in service if n not in answered]
    if with_steps:
        stepping = symbols("steps.py", r"\[")
        assert stepping, "no step symbol found"
        lines += [f"int32_t reiny_step_{n}(void) {{ return -1; }}" for n in stepping]
    source = Path(directory) / f"{name}.c"
    source.write_text("\n".join(lines) + "\n")
    library = source.with_suffix(".so")
    subprocess.run(["cc", "-shared", "-fPIC", "-o", library, source], check=True)
    return base.Library(library)


class OldLibraryTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = directory.name

    def unavailable(self, error, api, library):
        with self.assertRaises(error) as raised:
            api(library)
        self.assertEqual(raised.exception.status, base.Status.UNSUPPORTED)

    def test_a_library_without_steps_and_jobs_is_refused_only_on_opting_in(self):
        old = old_library(self.directory, "service", with_steps=False)
        with old.registry():
            pass
        self.unavailable(steps.StepsUnavailableError, steps.LocalSteps, old)
        self.unavailable(jobs.JobsUnavailableError, jobs.OwnedJobs, old)

    def test_a_library_with_steps_and_without_jobs_offers_only_steps(self):
        old = old_library(self.directory, "steps", with_steps=True)
        with old.registry():
            pass
        steps.LocalSteps(old)
        self.unavailable(jobs.JobsUnavailableError, jobs.OwnedJobs, old)


if __name__ == "__main__":
    unittest.main()
