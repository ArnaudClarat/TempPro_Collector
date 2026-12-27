"""Smoke tests ensuring application modules can be imported."""

import importlib
import unittest


APPLICATION_MODULES = (
    "config",
    "models",
    "timeutils",
    "decoder",
    "mapping",
    "assignment_service",
    "db",
    "watchdog",
    "weather",
    "interface",
    "manual_import",
    "main",
)


class ImportSmokeTests(unittest.TestCase):

    def test_application_modules_are_importable(self):
        for module_name in APPLICATION_MODULES:
            with self.subTest(module=module_name):
                importlib.import_module(module_name)


if __name__ == "__main__":
    unittest.main()