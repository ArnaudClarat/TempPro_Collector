
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

from heating_engine import HeatingEngine
from measurement_event import MeasurementEvent


class HeatingEngineTests(unittest.TestCase):

    def setUp(self):
        self.now = datetime(2026, 12, 26, 12, 0, tzinfo=timezone.utc)
        self._event_counter = 0

        self.engine = self.make_engine()

    def make_engine(self, **overrides):
        config = {
            "app_mode": "SIMULATION",
            "mode": "SIMULATION",
            "room_setpoints": {
                "Salle à manger": 20.0,
                "Bureau": 19.0,
            },
            "hysteresis_c": 0.5,
            "confirmation_max_gap_seconds": 120,
            "stale_seconds": 300,
            "evaluation_interval_seconds": 5,
            "now_fn": lambda: self.now,
        }
        config.update(overrides)
        return HeatingEngine(**config)

    def make_event(
        self,
        temperature=18.0,
        origin="LIVE",
        received_at=None,
        event_id=None,
        room_id=1,
        room_name="Salle à manger",
    ):
        self._event_counter += 1

        return MeasurementEvent(
            event_id=(
                event_id
                if event_id is not None
                else f"test-event-{self._event_counter}"
            ),
            sensor_id=room_id + 100 if room_id is not None else None,
            ble_id=f"{room_id:04X}" if room_id is not None else "FFFF",
            room_id=room_id,
            temperature=temperature,
            humidity=75,
            measured_at=self.now.replace(tzinfo=None),
            received_at=received_at or self.now,
            origin=origin,
            battery=0x21,
            room_name=room_name,
        )

    def send(self, temperature, **kwargs):
        self.engine.on_measurement(self.make_event(temperature, **kwargs))

    def advance(self, seconds):
        self.now += timedelta(seconds=seconds)

    def start_heating(self, room_id=1, room_name="Salle à manger"):
        target_temperature = {
            "Salle à manger": 20.0,
            "Bureau": 19.0,
        }[room_name]
        temperature = target_temperature - 0.3
        self.send(
            temperature,
            room_id=room_id,
            room_name=room_name,
        )
        self.advance(5)
        self.send(
            temperature,
            room_id=room_id,
            room_name=room_name,
        )

    # ---------------------------------------------------------
    # Existing demand and basic behavior tests
    # ---------------------------------------------------------

    def test_positive_demand_means_heating(self):
        self.engine.on_measurement(self.make_event(18.5))
        demand = self.engine.evaluate()[1]
        self.assertAlmostEqual(demand.signed_demand_c, 1.5)

    def test_negative_demand_means_cooling(self):
        self.engine.on_measurement(self.make_event(22.0))
        demand = self.engine.evaluate()[1]
        self.assertAlmostEqual(demand.signed_demand_c, -2.0)

    def test_hysteresis_band_produces_zero_demand(self):
        self.engine.on_measurement(self.make_event(19.8))
        demand = self.engine.evaluate()[1]
        self.assertEqual(demand.signed_demand_c, 0.0)

    def test_stale_measurement_produces_zero_demand(self):
        old_time = self.now - timedelta(seconds=301)
        self.engine.on_measurement(
            self.make_event(18.0, received_at=old_time)
        )
        self.assertEqual(self.engine.evaluate(), {})

    def test_recovery_measurements_are_ignored(self):
        self.engine.on_measurement(
            self.make_event(18.0, origin="RECOVERY")
        )
        self.assertEqual(self.engine.evaluate(), {})

    def test_only_live_measurements_are_accepted(self):
        for origin in ("RECOVERY", "REPLAY"):
            with self.subTest(origin=origin):
                self.engine.on_measurement(
                    self.make_event(18.0, origin=origin)
                )
        self.assertEqual(self.engine.evaluate(), {})

    def test_disabled_engine_does_not_calculate(self):
        engine = self.make_engine(mode="DISABLED")
        engine.on_measurement(self.make_event(18.0))
        self.assertEqual(engine.evaluate(), {})
        self.assertEqual(engine._rooms, {})

    def test_out_of_order_measurement_does_not_replace_latest(self):
        self.engine.on_measurement(self.make_event(18.0))

        older = self.now - timedelta(seconds=10)
        self.engine.on_measurement(
            self.make_event(19.0, received_at=older)
        )

        demand = self.engine.evaluate()[1]
        self.assertEqual(demand.temperature, 18.0)
        self.assertAlmostEqual(demand.signed_demand_c, 2.0)

    # ---------------------------------------------------------
    # Confirmation and hysteresis
    # ---------------------------------------------------------

    def test_start_requires_two_consecutive_live_measurements(self):
        self.engine.on_measurement(self.make_event(19.7))
        self.assertFalse(self.engine.evaluate()[1].heating_requested)

        self.advance(5)
        self.engine.on_measurement(self.make_event(19.7))
        self.assertTrue(self.engine.evaluate()[1].heating_requested)

    def test_stop_requires_two_consecutive_live_measurements(self):
        self.start_heating()

        self.advance(5)
        self.engine.on_measurement(self.make_event(20.3))
        self.assertTrue(self.engine.evaluate()[1].heating_requested)

        self.advance(5)
        self.engine.on_measurement(self.make_event(20.3))
        self.assertFalse(self.engine.evaluate()[1].heating_requested)

    def test_return_to_hysteresis_band_resets_confirmation(self):
        self.engine.on_measurement(self.make_event(19.7))

        self.advance(5)
        self.engine.on_measurement(self.make_event(20.0))
        self.assertFalse(self.engine.evaluate()[1].heating_requested)

        self.advance(5)
        self.engine.on_measurement(self.make_event(19.7))
        self.assertFalse(self.engine.evaluate()[1].heating_requested)

        self.advance(5)
        self.engine.on_measurement(self.make_event(19.7))
        self.assertTrue(self.engine.evaluate()[1].heating_requested)

    def test_duplicate_event_does_not_confirm_transition(self):
        self.engine.on_measurement(
            self.make_event(19.7, event_id="duplicate")
        )

        self.advance(5)
        self.engine.on_measurement(
            self.make_event(19.7, event_id="duplicate")
        )

        self.assertFalse(self.engine.evaluate()[1].heating_requested)

        self.advance(5)
        self.engine.on_measurement(
            self.make_event(19.7, event_id="new-event")
        )

        self.assertTrue(self.engine.evaluate()[1].heating_requested)

    def test_confirmation_gap_resets_counter(self):
        self.engine.on_measurement(self.make_event(19.7))

        self.engine.on_measurement(
            self.make_event(
                19.7,
                received_at=self.now + timedelta(seconds=121),
            )
        )

        self.assertFalse(self.engine.evaluate()[1].heating_requested)

        self.engine.on_measurement(
            self.make_event(
                19.7,
                received_at=self.now + timedelta(seconds=122),
            )
        )

        self.assertTrue(self.engine.evaluate()[1].heating_requested)

    def test_confirmation_gap_exactly_at_limit_is_accepted(self):
        self.engine.on_measurement(self.make_event(19.7))

        self.engine.on_measurement(
            self.make_event(
                19.7,
                received_at=self.now + timedelta(seconds=120),
            )
        )

        self.assertTrue(self.engine.evaluate()[1].heating_requested)

    def test_exact_start_threshold(self):
        self.send(19.75)
        self.advance(1)
        self.send(19.75)
        self.assertTrue(self.engine.evaluate()[1].heating_requested)

    def test_exact_stop_threshold(self):
        self.start_heating()

        self.advance(1)
        self.send(20.25)
        self.advance(1)
        self.send(20.25)

        self.assertFalse(self.engine.evaluate()[1].heating_requested)

    def test_transition_intervals_are_logged_per_room(self):
        with self.assertLogs(level="INFO") as captured:
            self.engine.on_measurement(self.make_event(19.7))
            self.advance(5)
            self.engine.on_measurement(self.make_event(19.7))
            self.advance(5)
            self.engine.on_measurement(self.make_event(20.3))
            self.advance(5)
            self.engine.on_measurement(self.make_event(20.3))

        self.assertTrue(
            any(
                "10.0 seconds since previous transition" in line
                for line in captured.output
            )
        )

    # ---------------------------------------------------------
    # Event validation and filtering
    # ---------------------------------------------------------

    def test_unknown_room_is_ignored(self):
        self.send(18.0, room_name="Pièce inconnue")
        self.assertEqual(self.engine.evaluate(), {})

    def test_missing_room_id_is_ignored(self):
        self.send(18.0, room_id=None)
        self.assertEqual(self.engine.evaluate(), {})

    def test_missing_room_name_is_ignored(self):
        self.send(18.0, room_name="")
        self.assertEqual(self.engine.evaluate(), {})

    def test_missing_event_id_is_ignored(self):
        self.engine.on_measurement(
            self.make_event(18.0, event_id="")
        )
        self.assertEqual(self.engine.evaluate(), {})

    def test_non_finite_temperature_is_ignored(self):
        for temperature in (
            float("nan"),
            float("inf"),
            float("-inf"),
        ):
            with self.subTest(temperature=temperature):
                self.send(temperature)

        self.assertEqual(self.engine.evaluate(), {})

    def test_old_measurement_is_ignored(self):
        old_time = self.now - timedelta(seconds=301)
        self.send(18.0, received_at=old_time)
        self.assertEqual(self.engine.evaluate(), {})

    def test_future_measurement_beyond_tolerance_is_ignored(self):
        future_time = self.now + timedelta(seconds=301)
        self.send(18.0, received_at=future_time)
        self.assertEqual(self.engine.evaluate(), {})

    def test_future_measurement_within_tolerance_is_accepted(self):
        future_time = self.now + timedelta(seconds=30)
        self.send(18.0, received_at=future_time)
        self.assertIn(1, self.engine.evaluate())

    def test_room_name_matching_is_case_insensitive(self):
        self.send(18.0, room_name="SALLE À MANGER")
        self.assertIn(1, self.engine.evaluate())

    # ---------------------------------------------------------
    # Staleness and fail-safe behavior
    # ---------------------------------------------------------

    def test_heating_request_is_cleared_when_room_becomes_stale(self):
        self.start_heating()
        self.assertTrue(self.engine.evaluate()[1].heating_requested)

        self.advance(301)
        state = self.engine.evaluate()[1]

        self.assertTrue(state.stale)
        self.assertFalse(state.heating_requested)
        self.assertEqual(state.signed_demand_c, 0.0)

    def test_stale_room_clears_confirmation_counters(self):
        self.engine.on_measurement(self.make_event(19.7))
        self.assertEqual(self.engine.evaluate()[1].confirmation_count, 1)

        self.advance(301)
        state = self.engine.evaluate()[1]

        self.assertTrue(state.stale)
        self.assertEqual(state.confirmation_count, 0)

    def test_fresh_measurement_restores_room_operation(self):
        self.start_heating()

        self.advance(301)
        self.engine.evaluate()

        self.advance(1)
        self.send(19.7)
        self.advance(1)
        self.send(19.7)

        self.assertTrue(self.engine.evaluate()[1].heating_requested)

    # ---------------------------------------------------------
    # Multiple rooms and shared boiler
    # ---------------------------------------------------------

    def test_rooms_have_independent_heating_states(self):
        self.start_heating(1, "Salle à manger")

        self.advance(1)
        self.start_heating(2, "Bureau")

        results = self.engine.evaluate()

        self.assertTrue(results[1].heating_requested)
        self.assertTrue(results[2].heating_requested)

    def test_boiler_remains_requested_if_one_room_still_needs_heat(self):
        self.start_heating(1, "Salle à manger")

        self.advance(1)
        self.start_heating(2, "Bureau")

        self.assertTrue(self.engine._boiler_requested)

        # Arrêt de la Salle à manger, le Bureau demande encore du chauffage.
        self.advance(1)
        self.send(21.0, room_id=1, room_name="Salle à manger")
        self.advance(1)
        self.send(21.0, room_id=1, room_name="Salle à manger")

        self.assertTrue(self.engine._boiler_requested)

    def test_boiler_stops_when_all_rooms_stop(self):
        self.start_heating()

        self.advance(1)
        self.send(21.0)
        self.advance(1)
        self.send(21.0)

        self.assertFalse(self.engine._boiler_requested)

    def test_boiler_stops_when_last_heating_room_becomes_stale(self):
        self.start_heating()
        self.assertTrue(self.engine._boiler_requested)

        self.advance(301)
        self.engine.evaluate()

        self.assertFalse(self.engine._boiler_requested)

    # ---------------------------------------------------------
    # Demand and actuation permissions
    # ---------------------------------------------------------

    def test_signed_demand_is_positive_when_too_cold(self):
        self.send(18.5)
        self.assertAlmostEqual(
            self.engine.evaluate()[1].signed_demand_c,
            1.5,
        )

    def test_signed_demand_is_negative_when_too_warm(self):
        self.send(22.0)
        self.assertAlmostEqual(
            self.engine.evaluate()[1].signed_demand_c,
            -2.0,
        )

    def test_signed_demand_is_zero_inside_hysteresis(self):
        self.send(20.0)
        self.assertEqual(
            self.engine.evaluate()[1].signed_demand_c,
            0.0,
        )

    def test_simulation_never_permits_physical_actuation(self):
        self.start_heating()
        state = self.engine.evaluate()[1]

        self.assertTrue(state.heating_requested)
        self.assertFalse(state.actuation_permitted)

    def test_production_actuation_permission_requires_heating_request(self):
        engine = self.make_engine(
            app_mode="PRODUCTION",
            mode="PRODUCTION",
        )

        engine.on_measurement(self.make_event(19.7))
        self.assertFalse(engine.evaluate()[1].actuation_permitted)

        self.advance(5)
        engine.on_measurement(
            self.make_event(19.7, event_id="production-second")
        )

        self.assertTrue(engine.evaluate()[1].actuation_permitted)

    # ---------------------------------------------------------
    # Configuration validation
    # ---------------------------------------------------------

    def test_invalid_app_mode_is_rejected(self):
        with self.assertRaises(ValueError):
            self.make_engine(app_mode="INVALID")

    def test_invalid_engine_mode_is_rejected(self):
        with self.assertRaises(ValueError):
            self.make_engine(mode="INVALID")

    def test_production_heating_requires_production_app(self):
        with self.assertRaises(ValueError):
            self.make_engine(
                app_mode="SIMULATION",
                mode="PRODUCTION",
            )

    def test_cooling_actuation_requires_production_modes(self):
        with self.assertRaises(ValueError):
            self.make_engine(cooling_actuation_enabled=True)

    def test_invalid_hysteresis_is_rejected(self):
        for value in (0, -0.1, 5.1):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    self.make_engine(hysteresis_c=value)

    def test_invalid_confirmation_gap_is_rejected(self):
        with self.assertRaises(ValueError):
            self.make_engine(confirmation_max_gap_seconds=0)

    def test_invalid_stale_timeout_is_rejected(self):
        with self.assertRaises(ValueError):
            self.make_engine(stale_seconds=0)

    def test_invalid_evaluation_interval_is_rejected(self):
        with self.assertRaises(ValueError):
            self.make_engine(evaluation_interval_seconds=0)

    # ---------------------------------------------------------
    # Physical command boundary
    # ---------------------------------------------------------

    def test_production_mode_calls_boiler_command(self):
        engine = self.make_engine(
            app_mode="PRODUCTION",
            mode="PRODUCTION",
        )

        with patch.object(engine, "command_boiler") as command:
            engine.on_measurement(self.make_event(19.7))

            self.advance(5)
            engine.on_measurement(
                self.make_event(19.7, event_id="production-second")
            )

            command.assert_called_once_with(True)

    def test_simulation_mode_never_calls_boiler_command(self):
        with patch.object(self.engine, "command_boiler") as command:
            self.start_heating()
            command.assert_not_called()

    def test_disabled_mode_never_calls_boiler_command(self):
        engine = self.make_engine(mode="DISABLED")

        with patch.object(engine, "command_boiler") as command:
            engine.on_measurement(self.make_event(18.0))
            engine.evaluate()
            command.assert_not_called()


if __name__ == "__main__":
    unittest.main(verbosity=2)
