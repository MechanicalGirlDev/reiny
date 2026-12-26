"""Real Local-step ABI acceptance; no scheduler mocks or service-test edits."""

import ctypes as C
import os
from pathlib import Path

import reiny_component as base
from reiny_component import steps
import unittest

from component_step_node import (
    NS, INITIAL, DT, encoded,
    number, NodeState, Node,
)
from component_step_support import Fixture
from component_step_value_cases import ValueCases
from component_step_registration_cases import RegistrationCases
from component_step_lifecycle_cases import LifecycleCases


class ManagedStepTests(ValueCases, RegistrationCases, LifecycleCases, unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.library = base.Library(Path(os.environ["REINY_STEP_LIBRARY"]).resolve(strict=True))
        cls.api = steps.LocalSteps(cls.library)


if __name__ == "__main__":
    unittest.main()
