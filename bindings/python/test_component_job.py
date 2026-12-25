"""Actual owned native jobs: gates, joins and immutable retained observations."""

import ctypes as C
import gc
import os
from pathlib import Path

import reiny_component as base
from reiny_component import jobs
import unittest

from component_job_worker import (
    NS, PROGRESS, SUCCESS, State,
    GatedWorker,
)
from component_job_support import Fixture
from component_job_completion_cases import CompletionCases
from component_job_ownership_cases import OwnershipCases
from component_job_error_cases import ErrorCases


class OwnedJobTests(CompletionCases, OwnershipCases, ErrorCases, unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.library = base.Library(Path(os.environ["REINY_JOB_LIBRARY"]).resolve(strict=True))
        cls.api = jobs.OwnedJobs(cls.library)


if __name__ == "__main__":
    unittest.main()
