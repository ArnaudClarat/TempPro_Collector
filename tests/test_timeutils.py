"""Tests for local-time and UTC conversion helpers."""

import unittest
from datetime import datetime, timezone
from unittest.mock import patch
from zoneinfo import ZoneInfo

import timeutils


UTC = timezone.utc
BRUSSELS = ZoneInfo("Europe/Brussels")


def utc(year, month, day, hour, minute):
    return datetime(year, month, day, hour, minute, tzinfo=UTC)


class TimezoneConfigurationTests(unittest.TestCase):

    def setUp(self):
        timeutils.get_local_timezone.cache_clear()
        self.addCleanup(timeutils.get_local_timezone.cache_clear)

    def test_loads_configured_timezone_and_caches_result(self):
        with (
            patch.object(timeutils, "LOCAL_TZ_NAME", " Europe/Brussels "),
            patch.object(timeutils, "_differs_from_machine", return_value=False) as differs,
        ):
            first = timeutils.get_local_timezone()
            second = timeutils.get_local_timezone()

        self.assertIsNotNone(first)
        self.assertEqual(first.key, "Europe/Brussels")
        self.assertIs(first, second)
        differs.assert_called_once_with(first)

    def test_missing_timezone_uses_machine_timezone_and_warns_once(self):
        with (
            patch.object(timeutils, "LOCAL_TZ_NAME", None),
            self.assertLogs(level="WARNING") as captured,
        ):
            first = timeutils.get_local_timezone()
            second = timeutils.get_local_timezone()

        self.assertIsNone(first)
        self.assertIsNone(second)
        self.assertEqual(len(captured.output), 1)
        self.assertIn("TZ is not set", captured.output[0])

    def test_unknown_timezone_uses_machine_timezone(self):
        with (
            patch.object(timeutils, "LOCAL_TZ_NAME", "Invalid/Timezone"),
            self.assertLogs(level="WARNING") as captured,
        ):
            result = timeutils.get_local_timezone()

        self.assertIsNone(result)
        self.assertIn("Unknown timezone", captured.output[0])

    def test_timezone_different_from_machine_generates_warning(self):
        with (
            patch.object(timeutils, "LOCAL_TZ_NAME", "Europe/Brussels"),
            patch.object(timeutils, "_differs_from_machine", return_value=True),
            self.assertLogs(level="WARNING") as captured,
        ):
            result = timeutils.get_local_timezone()

        self.assertEqual(result.key, "Europe/Brussels")
        self.assertIn("differs from the machine's timezone", captured.output[0])

    def test_timezone_label(self):
        self.assertEqual(
            timeutils.timezone_label(BRUSSELS),
            "Europe/Brussels",
        )
        self.assertEqual(
            timeutils.timezone_label(None),
            "the machine's local time",
        )


class LocalSeriesConversionTests(unittest.TestCase):

    def test_converts_ordinary_winter_times(self):
        local_times = [
            datetime(2026, 1, 15, 12, 0),
            datetime(2026, 1, 15, 12, 5),
            datetime(2026, 1, 15, 12, 10),
        ]

        result = timeutils.local_series_to_utc(local_times, BRUSSELS)

        self.assertEqual(result, [
            utc(2026, 1, 15, 11, 0),
            utc(2026, 1, 15, 11, 5),
            utc(2026, 1, 15, 11, 10),
        ])

    def test_identifies_both_passes_of_repeated_hour_ascending(self):
        local_times = [
            datetime(2026, 10, 25, 1, 55),
            datetime(2026, 10, 25, 2, 0),
            datetime(2026, 10, 25, 2, 30),
            datetime(2026, 10, 25, 2, 55),
            datetime(2026, 10, 25, 2, 0),
            datetime(2026, 10, 25, 2, 30),
            datetime(2026, 10, 25, 2, 55),
            datetime(2026, 10, 25, 3, 0),
        ]

        result = timeutils.local_series_to_utc(local_times, BRUSSELS)

        self.assertEqual(result, [
            utc(2026, 10, 24, 23, 55),
            utc(2026, 10, 25, 0, 0),
            utc(2026, 10, 25, 0, 30),
            utc(2026, 10, 25, 0, 55),
            utc(2026, 10, 25, 1, 0),
            utc(2026, 10, 25, 1, 30),
            utc(2026, 10, 25, 1, 55),
            utc(2026, 10, 25, 2, 0),
        ])

    def test_identifies_both_passes_of_repeated_hour_descending(self):
        local_times = [
            datetime(2026, 10, 25, 3, 0),
            datetime(2026, 10, 25, 2, 55),
            datetime(2026, 10, 25, 2, 30),
            datetime(2026, 10, 25, 2, 0),
            datetime(2026, 10, 25, 2, 55),
            datetime(2026, 10, 25, 2, 30),
            datetime(2026, 10, 25, 2, 0),
            datetime(2026, 10, 25, 1, 55),
        ]

        result = timeutils.local_series_to_utc(local_times, BRUSSELS)

        self.assertEqual(result, [
            utc(2026, 10, 25, 2, 0),
            utc(2026, 10, 25, 1, 55),
            utc(2026, 10, 25, 1, 30),
            utc(2026, 10, 25, 1, 0),
            utc(2026, 10, 25, 0, 55),
            utc(2026, 10, 25, 0, 30),
            utc(2026, 10, 25, 0, 0),
            utc(2026, 10, 24, 23, 55),
        ])

    def test_series_starting_inside_repeated_hour_warns_and_uses_first_pass(self):
        local_times = [
            datetime(2026, 10, 25, 2, 0),
            datetime(2026, 10, 25, 2, 5),
        ]

        with self.assertLogs(level="WARNING") as captured:
            result = timeutils.local_series_to_utc(local_times, BRUSSELS)

        self.assertEqual(result, [
            utc(2026, 10, 25, 0, 0),
            utc(2026, 10, 25, 0, 5),
        ])
        self.assertIn("starts inside the repeated hour", captured.output[0])

    def test_single_ambiguous_time_uses_first_pass(self):
        local_times = [datetime(2026, 10, 25, 2, 30)]

        with self.assertLogs(level="WARNING"):
            result = timeutils.local_series_to_utc(local_times, BRUSSELS)

        self.assertEqual(result, [utc(2026, 10, 25, 0, 30)])

    def test_nonexistent_spring_time_uses_first_interpretation(self):
        # 02:30 does not exist in Brussels on this date.
        local_times = [datetime(2026, 3, 29, 2, 30)]

        result = timeutils.local_series_to_utc(local_times, BRUSSELS)

        self.assertEqual(result, [utc(2026, 3, 29, 1, 30)])


class BackdateHistoryTests(unittest.TestCase):

    def test_empty_history_returns_empty_list(self):
        self.assertEqual(
            timeutils.backdate_from_newest([], BRUSSELS),
            [],
        )

    def test_regular_history_is_backdated_from_newest(self):
        local_times = [
            datetime(2026, 1, 15, 10, 0),
            datetime(2026, 1, 15, 10, 5),
            datetime(2026, 1, 15, 10, 10),
        ]

        result = timeutils.backdate_from_newest(
            local_times,
            BRUSSELS,
            interval_minutes=5,
            now_utc=utc(2026, 1, 15, 9, 15),
        )

        self.assertEqual(result, [
            utc(2026, 1, 15, 9, 0),
            utc(2026, 1, 15, 9, 5),
            utc(2026, 1, 15, 9, 10),
        ])

    def test_repeated_hour_selects_second_pass_when_closer_to_now(self):
        local_times = [
            datetime(2026, 10, 25, 1, 55),
            datetime(2026, 10, 25, 2, 0),
            datetime(2026, 10, 25, 2, 5),
            datetime(2026, 10, 25, 2, 10),
        ]

        result = timeutils.backdate_from_newest(
            local_times,
            BRUSSELS,
            interval_minutes=5,
            now_utc=utc(2026, 10, 25, 1, 12),
        )

        self.assertEqual(result, [
            utc(2026, 10, 25, 0, 55),
            utc(2026, 10, 25, 1, 0),
            utc(2026, 10, 25, 1, 5),
            utc(2026, 10, 25, 1, 10),
        ])

    def test_repeated_hour_selects_first_pass_when_closer_to_now(self):
        local_times = [
            datetime(2026, 10, 25, 1, 55),
            datetime(2026, 10, 25, 2, 0),
            datetime(2026, 10, 25, 2, 5),
            datetime(2026, 10, 25, 2, 10),
        ]

        result = timeutils.backdate_from_newest(
            local_times,
            BRUSSELS,
            interval_minutes=5,
            now_utc=utc(2026, 10, 25, 0, 12),
        )

        self.assertEqual(result, [
            utc(2026, 10, 24, 23, 55),
            utc(2026, 10, 25, 0, 0),
            utc(2026, 10, 25, 0, 5),
            utc(2026, 10, 25, 0, 10),
        ])

    def test_irregular_history_falls_back_to_individual_conversion(self):
        local_times = [
            datetime(2026, 1, 15, 10, 0),
            datetime(2026, 1, 15, 10, 10),
            datetime(2026, 1, 15, 10, 25),
        ]

        with self.assertLogs(level="WARNING") as captured:
            result = timeutils.backdate_from_newest(
                local_times,
                BRUSSELS,
                interval_minutes=5,
                now_utc=utc(2026, 1, 15, 10, 30),
            )

        self.assertEqual(result, [
            utc(2026, 1, 15, 9, 0),
            utc(2026, 1, 15, 9, 10),
            utc(2026, 1, 15, 9, 25),
        ])
        self.assertIn("not evenly spaced", captured.output[0])

    def test_seconds_and_microseconds_are_removed_before_backdating(self):
        local_times = [
            datetime(2026, 1, 15, 10, 0, 30, 500000),
            datetime(2026, 1, 15, 10, 1, 44, 900000),
        ]

        result = timeutils.backdate_from_newest(
            local_times,
            ZoneInfo("UTC"),
            interval_minutes=1,
            now_utc=utc(2026, 1, 15, 10, 2),
        )

        self.assertEqual(result, [
            utc(2026, 1, 15, 10, 0),
            utc(2026, 1, 15, 10, 1),
        ])


if __name__ == "__main__":
    unittest.main()