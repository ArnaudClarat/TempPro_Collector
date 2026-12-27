"""Heating engine: room state and signed temperature demand."""
import asyncio, logging, math
from collections import OrderedDict
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable

from measurement_event import MeasurementEvent


@dataclass(frozen=True, slots=True)
class RoomDemand:
    room_id: int
    room_name: str
    temperature: float
    target_temperature: float
    signed_demand_c: float
    measured_at: datetime
    received_at: datetime
    stale: bool
    heating_requested: bool
    confirmation_count: int
    actuation_permitted: bool

@dataclass(slots=True)
class _RoomState:
    latest: MeasurementEvent | None = None
    heating_requested: bool = False
    start_confirmations: int = 0
    stop_confirmations: int = 0
    last_confirmation_at: datetime | None = None
    last_received_at: datetime | None = None
    last_transition_at: datetime | None = None

class HeatingEngine:

    def __init__(
        self,
        *,
        app_mode: str,
        mode: str,
        room_setpoints: dict[str, float],
        hysteresis_c: float,
        stale_seconds: int,
        confirmation_max_gap_seconds: int = 120,
        evaluation_interval_seconds: float = 5,
        cooling_actuation_enabled: bool = False,
        now_fn: Callable[[], datetime] | None = None,
    ):
        if app_mode not in {"SIMULATION", "PRODUCTION"}:
            raise ValueError(f"Invalid app mode: {app_mode}")

        if mode not in {"DISABLED", "SIMULATION", "PRODUCTION"}:
            raise ValueError(f"Invalid heating engine mode: {mode}")

        if mode == "PRODUCTION" and app_mode != "PRODUCTION":
            raise ValueError(
                "Production heating requires production application mode."
            )

        if cooling_actuation_enabled and (
            app_mode != "PRODUCTION" or mode != "PRODUCTION"
        ):
            raise ValueError(
                "Cooling actuation requires both production modes."
            )

        if not 0 < hysteresis_c <= 5:
            raise ValueError("Total hysteresis must be between 0 and 5 °C.")

        if confirmation_max_gap_seconds < 1:
            raise ValueError("Confirmation maximum gap must be positive.")

        if stale_seconds < 1 or evaluation_interval_seconds <= 0:
            raise ValueError("Invalid heating timing configuration.")

        self.app_mode = app_mode
        self.mode = mode
        self.hysteresis_c = float(hysteresis_c)
        self.stale_seconds = int(stale_seconds)
        self.confirmation_max_gap_seconds = int(
            confirmation_max_gap_seconds
        )
        self.evaluation_interval_seconds = float(
            evaluation_interval_seconds
        )
        self.cooling_actuation_enabled = cooling_actuation_enabled

        self.room_setpoints = {
            name.strip().casefold(): float(value)
            for name, value in room_setpoints.items()
        }

        self._now = now_fn or (lambda: datetime.now(timezone.utc))
        self._rooms: dict[int, _RoomState] = {}

        # Bounded duplicate protection; avoids unbounded memory growth.
        self._seen_event_ids: OrderedDict[str, None] = OrderedDict()
        self._max_seen_event_ids = 4096

        # Aggregate request for the shared boiler.
        self._boiler_requested = False
        self._last_boiler_transition_at: datetime | None = None

    @staticmethod
    def _utc(value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)

    def _log_room_transition(
        self,
        state: _RoomState,
        room_name: str,
        room_id: int,
        state_label: str,
        received_at: datetime,
    ) -> None:
        if state.last_transition_at is None:
            logging.info(
                "[HEATING] %s (%s): %s (first transition).",
                room_name,
                room_id,
                state_label,
            )
        else:
            elapsed = (
                received_at - state.last_transition_at
            ).total_seconds()
    
            logging.info(
                "[HEATING] %s (%s): %s; "
                "%.1f seconds since previous transition.",
                room_name,
                room_id,
                state_label,
                elapsed,
            )
    
        state.last_transition_at = received_at

    def on_measurement(self, event: MeasurementEvent) -> None:
        """Process one genuine LIVE measurement."""

        if self.mode == "DISABLED":
            return

        now = self._utc(self._now())
        self._expire_stale_rooms(now)

        # Only actual live observations may confirm a transition.
        if event.origin != "LIVE":
            return

        if (
            event.room_id is None
            or not event.room_name
            or not event.event_id
        ):
            return

        room_name = event.room_name.strip()
        room_key = room_name.casefold()

        if room_key not in self.room_setpoints:
            return

        if not math.isfinite(event.temperature):
            return

        received_at = self._utc(event.received_at)
        age = (now - received_at).total_seconds()

        # Reject old events and timestamps implausibly far in the future.
        if age > self.stale_seconds or age < -self.stale_seconds:
            return

        if event.event_id in self._seen_event_ids:
            return

        state = self._rooms.setdefault(event.room_id, _RoomState())

        # Received timestamps must advance for a room.
        if (
            state.last_received_at is not None
            and received_at <= state.last_received_at
        ):
            return

        self._seen_event_ids[event.event_id] = None
        if len(self._seen_event_ids) > self._max_seen_event_ids:
            self._seen_event_ids.popitem(last=False)

        # A long gap breaks the consecutive-confirmation sequence.
        if state.last_confirmation_at is not None:
            gap = (
                received_at - state.last_confirmation_at
            ).total_seconds()

            if gap > self.confirmation_max_gap_seconds:
                state.start_confirmations = 0
                state.stop_confirmations = 0
                state.last_confirmation_at = None

        state.latest = event
        state.last_received_at = received_at

        target = self.room_setpoints[room_key]
        half_band = self.hysteresis_c / 2
        start_threshold = target - half_band
        stop_threshold = target + half_band

        if event.temperature <= start_threshold:
            state.stop_confirmations = 0

            if not state.heating_requested:
                state.start_confirmations += 1
                state.last_confirmation_at = received_at

                if state.start_confirmations >= 2:
                    state.heating_requested = True
                    state.start_confirmations = 0
                    state.last_confirmation_at = None

                    self._log_room_transition(
                        state, room_name, event.room_id, "MARCHE", received_at
                    )

                    logging.info(
                        "[HEATING] MARCHE confirmed for %s (%s) "
                        "after 2 LIVE measurements; temperature %.2f °C.",
                        room_name,
                        event.room_id,
                        event.temperature,
                    )
            else:
                state.start_confirmations = 0
                state.last_confirmation_at = None

        elif event.temperature >= stop_threshold:
            state.start_confirmations = 0

            if state.heating_requested:
                state.stop_confirmations += 1
                state.last_confirmation_at = received_at

                if state.stop_confirmations >= 2:
                    state.heating_requested = False
                    state.stop_confirmations = 0
                    state.last_confirmation_at = None

                    self._log_room_transition(
                        state, room_name, event.room_id, "ARRÊT", received_at
                    )

                    logging.info(
                        "[HEATING] ARRÊT confirmed for %s (%s) "
                        "after 2 LIVE measurements; temperature %.2f °C.",
                        room_name,
                        event.room_id,
                        event.temperature,
                    )
            else:
                state.stop_confirmations = 0
                state.last_confirmation_at = None

        else:
            # Returning to the hysteresis band cancels any pending confirmation.
            state.start_confirmations = 0
            state.stop_confirmations = 0
            state.last_confirmation_at = None

        self._update_boiler_request(now)

    def _expire_stale_rooms(self, now: datetime) -> None:
        """Fail safe: a stale room no longer requests boiler heat."""

        for room_id, state in self._rooms.items():
            if state.latest is None:
                continue

            age = (
                now - self._utc(state.latest.received_at)
            ).total_seconds()

            if age > self.stale_seconds:
                if state.heating_requested:
                    logging.warning(
                        "[HEATING] Sensor for room %s is stale; "
                        "clearing its heating request.",
                        room_id,
                    )

                state.heating_requested = False
                state.start_confirmations = 0
                state.stop_confirmations = 0
                state.last_confirmation_at = None

    def _update_boiler_request(self, now: datetime) -> None:
        """Aggregate room requests into one shared boiler request."""

        desired = any(
            state.heating_requested
            and state.latest is not None
            and (
                now - self._utc(state.latest.received_at)
            ).total_seconds() <= self.stale_seconds
            for state in self._rooms.values()
        )

        if desired == self._boiler_requested:
            return

        state_label = "MARCHE" if desired else "ARRÊT"

        if self._last_boiler_transition_at is None:
            logging.info(
                "[HEATING] Boiler request: %s (first transition).",
                state_label,
            )
        else:
            elapsed = (
                now - self._last_boiler_transition_at
            ).total_seconds()

            logging.info(
                "[HEATING] Boiler request: %s; "
                "%.1f seconds since previous transition.",
                state_label,
                elapsed,
            )

        self._boiler_requested = desired
        self._last_boiler_transition_at = now

        if (
            self.app_mode == "PRODUCTION"
            and self.mode == "PRODUCTION"
        ):
            self.command_boiler(desired)

    def command_boiler(self, turn_on: bool) -> None:
        """Physical boiler driver placeholder. No hardware action is implemented."""
        requested_state = "MARCHE" if turn_on else "ARRÊT"
        print(
            "[HEATING] Physical boiler command is not ready. "
            f"Requested state {requested_state} was NOT sent."
        )

    def evaluate(
        self,
        now: datetime | None = None,
    ) -> dict[int, RoomDemand]:
        """Return the current state and diagnostic demand for every known room."""

        if self.mode == "DISABLED":
            return {}

        current_time = self._utc(now or self._now())
        self._expire_stale_rooms(current_time)
        self._update_boiler_request(current_time)

        results: dict[int, RoomDemand] = {}

        for room_id, state in self._rooms.items():
            event = state.latest
            if event is None or not event.room_name:
                continue

            room_name = event.room_name.strip()
            target = self.room_setpoints[room_name.casefold()]
            received_at = self._utc(event.received_at)

            age = (
                current_time - received_at
            ).total_seconds()
            stale = age > self.stale_seconds

            error = target - event.temperature
            half_band = self.hysteresis_c / 2

            signed_demand = (
                0.0
                if stale or abs(error) <= half_band
                else error
            )

            confirmation_count = (
                state.stop_confirmations
                if state.heating_requested
                else state.start_confirmations
            )

            results[room_id] = RoomDemand(
                room_id=room_id,
                room_name=room_name,
                temperature=event.temperature,
                target_temperature=target,
                signed_demand_c=signed_demand,
                measured_at=event.measured_at,
                received_at=received_at,
                stale=stale,
                heating_requested=state.heating_requested and not stale,
                confirmation_count=confirmation_count,
                actuation_permitted=(
                    self.app_mode == "PRODUCTION"
                    and self.mode == "PRODUCTION"
                    and state.heating_requested
                    and not stale
                ),
            )

        return results

    async def run(self) -> None:
        """Periodically evaluate freshness, including when no new packet arrives."""

        if self.mode == "DISABLED":
            logging.info("[HEATING] Engine disabled.")
            return

        try:
            while True:
                self.evaluate()
                await asyncio.sleep(self.evaluation_interval_seconds)
        except asyncio.CancelledError:
            logging.info("[HEATING] Engine stopped.")
            raise