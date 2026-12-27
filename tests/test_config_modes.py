"""Configuration mode tests, isolated from the developer environment."""

import os, subprocess, sys, unittest
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]
COLLECTOR_DIR = PROJECT_ROOT / "collector"


class ConfigModeTests(unittest.TestCase):

    def run_config(self, **settings):
        environment = os.environ.copy()

        prefixes = (
            "APP_",
            "PERSISTENCE_",
            "HEATING_",
            "PG_",
            "AGROMET_",
            "IRM_",
            "UI_",
            "DB_",
            "LOCAL_",
        )

        for name in list(environment):
            if name == "TZ" or name == "COOLING_ACTUATION_ENABLED":
                environment.pop(name, None)
            elif name.startswith(prefixes):
                environment.pop(name, None)

        environment["PYTHON_DOTENV_DISABLED"] = "1"
        environment.update({
            "APP_LOG_LEVEL": "INFO",
            "AGROMET_ENABLED": "false",
            "UI_ENABLED": "false",
            "HEATING_ROOM_SETPOINTS_JSON": "{}",
        })
        environment.update({
            name: str(value) for name, value in settings.items()
        })

        return subprocess.run(
            [
                sys.executable,
                "-c",
                (
                    "import config; "
                    "print(config.APP_MODE, "
                    "config.PERSISTENCE_MODE, "
                    "config.HEATING_ENGINE_MODE, "
                    "config.COOLING_ACTUATION_ENABLED)"
                ),
            ],
            cwd=PROJECT_ROOT,
            env={
                **environment,
                "PYTHONPATH": str(COLLECTOR_DIR),
            },
            capture_output=True,
            text=True,
            check=False,
        )

    def test_persistence_and_heating_modes_are_independent(self):
        result = self.run_config(
            PERSISTENCE_MODE="HEAVY",
            HEATING_ENGINE_MODE="SIMULATION",
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("HEAVY SIMULATION False", result.stdout)

        result = self.run_config(
            PERSISTENCE_MODE="LIGHT",
            HEATING_ENGINE_MODE="PRODUCTION",
            APP_MODE="PRODUCTION"
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("LIGHT PRODUCTION False", result.stdout)

    def test_light_mode_does_not_require_postgresql(self):
        result = self.run_config(
            PERSISTENCE_MODE="LIGHT",
            PG_HOST="",
            PG_DB="",
            PG_USER="",
        )
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_heavy_mode_requires_postgresql_settings(self):
        result = self.run_config(
            PERSISTENCE_MODE="HEAVY",
            PG_HOST="",
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("PG_HOST, PG_DB and PG_USER", result.stderr)

    def test_invalid_persistence_mode_is_rejected(self):
        result = self.run_config(PERSISTENCE_MODE="REMOTE")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("PERSISTENCE_MODE", result.stderr)

    def test_invalid_heating_engine_mode_is_rejected(self):
        result = self.run_config(HEATING_ENGINE_MODE="AUTOMATIC")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("HEATING_ENGINE_MODE", result.stderr)

    def test_cooling_actuation_requires_production_engine(self):
        for mode in ("DISABLED", "SIMULATION"):
            with self.subTest(mode=mode):
                result = self.run_config(
                    HEATING_ENGINE_MODE=mode,
                    COOLING_ACTUATION_ENABLED="true",
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("requires", result.stderr)

    def test_cooling_actuation_can_be_explicitly_enabled_in_production(self):
        result = self.run_config(
            APP_MODE="PRODUCTION",
            HEATING_ENGINE_MODE="PRODUCTION",
            COOLING_ACTUATION_ENABLED="true",
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("True", result.stdout)

    def test_app_mode_defaults_to_simulation(self):
        result = self.run_config()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("SIMULATION LIGHT DISABLED False", result.stdout)

    def test_invalid_app_mode_is_rejected(self):
        result = self.run_config(APP_MODE="TEST")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("APP_MODE", result.stderr)

    def test_production_heating_requires_production_app(self):
        result = self.run_config(
            HEATING_ENGINE_MODE="PRODUCTION",
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("requires APP_MODE=PRODUCTION", result.stderr)

if __name__ == "__main__":
    unittest.main()