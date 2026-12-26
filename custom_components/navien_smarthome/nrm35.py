"""NRM-35D (011) only. Experimental, disabled by default.

Android 2.13.0 places the one-room mask first in param for these three
commands. The API layer prepends it once. Never retry with another format.
"""
from __future__ import annotations

import asyncio
import math
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

from homeassistant.exceptions import HomeAssistantError

from .api import NavienSmartError
from .boiler import BoilerDevice
from .const import (
    BOILER_CMD_GOOUT, BOILER_CMD_INSIDE, BOILER_CMD_TIME_CYCLE,
    BOILER_MODE_OFF, BOILER_MODE_HOTWATER_ONLY, NRM35_HOURS, NRM35_MINUTES,
    BOILER_KEEP_MESSAGES, BOILER_REQ_STATUS, CONF_NRM35_CONTROL, NRM35_MODEL,
)

if TYPE_CHECKING:
    from .coordinator import NavienSmartCoordinator

MODES = {5: "실내난방", 4: "외출", 7: "반복예약"}
CHECK_KEYS = ("operationMode", "insideTemperatureSetting", "hotWaterTemperatureSetting",
              "timeCycleReservationSettingHour", "timeCycleReservationSettingMinute",
              "dayCycleReservationSetting")
QUEUE_TIMEOUT = 60
READ_TIMEOUT = 15
CONFIRM_TIMEOUT = 35
READBACK_DELAY = 5
Rooms = dict[int, dict[str, Any]]


def extended_control(coordinator: NavienSmartCoordinator, boiler: BoilerDevice) -> bool:
    """Use the previous opt-in key so upgrades retain the existing room entities."""
    return (boiler.model_code == NRM35_MODEL
            and coordinator.config_entry.options.get(CONF_NRM35_CONTROL) is True)


def room_count(boiler: BoilerDevice) -> int:
    count = boiler.feature.get("roomCount")
    bounds = boiler.temperature_range("inside")
    if (boiler.model_code != NRM35_MODEL or type(count) is not int or not 1 <= count <= 8
            or boiler.feature.get("insideUse") not in (2, 3)
            or not bounds or not 10 <= bounds[0] < bounds[1] <= 40
            or boiler.feature.get("insideTemperatureIncrementUnitType", boiler.step_for("inside"))
            != boiler.step_for("inside")):
        return 0
    return count


def presets(boiler: BoilerDevice) -> list[str]:
    result = ["실내난방"]
    if boiler.feature.get("gooutUse") == 2:
        result.append("외출")
    if boiler.feature.get("timeCycleReservationUse") == 2:
        result.append("반복예약")
    return result


def full_status(raw: Any, count: int) -> Rooms | None:
    # Never confirm a write from the coordinator's merged, possibly old cache.
    if not isinstance(raw, list) or len(raw) != count:
        return None
    rooms = {}
    for item in raw:
        if not isinstance(item, dict):
            return None
        i = item.get("ordering")
        if type(i) is not int or not 1 <= i <= count or i in rooms:
            raise HomeAssistantError("방 번호가 올바르지 않습니다.")
        if not {"operationMode", "insideTemperatureSetting", "hotWaterTemperatureSetting",
                "timeCycleReservationSettingHour", "timeCycleReservationSettingMinute"} <= item.keys():
            return None
        if (item.get("errorCode") != 0 or type(item["operationMode"]) is not int
                or item["operationMode"] not in (1, 4, 5, 7, 8, 10)):
            raise HomeAssistantError("각방 오류 또는 알 수 없는 운전 모드가 있습니다.")
        rooms[i] = dict(item)
    return rooms


HOUR = "timeCycleReservationSettingHour"
MINUTE = "timeCycleReservationSettingMinute"
CYCLE_OPTIONS = {
    HOUR: {f"{n}시간마다": n for n in NRM35_HOURS},
    MINUTE: {f"{n}분 가동": n for n in NRM35_MINUTES},
}


def valid_cycle(row: dict) -> bool:
    return all(type(row.get(key)) is int and row[key] in options.values()
               for key, options in CYCLE_OPTIONS.items())


def plan(boiler: BoilerDevice, current: dict, mode: str, value: float | None,
         cycle: tuple[str, str] | None = None):
    if current.get("operationMode") in (BOILER_MODE_OFF, BOILER_MODE_HOTWATER_ONLY):
        raise HomeAssistantError("난방이 꺼진 방입니다. 앱이나 조절기에서 먼저 켜 주세요.")
    if cycle is not None and (mode != "반복예약" or current.get("operationMode") != 7):
        raise HomeAssistantError("먼저 해당 방의 반복예약 모드를 선택하세요.")
    if mode not in presets(boiler) or (mode != "실내난방" and value is not None):
        raise HomeAssistantError("지원하지 않는 각방 모드 또는 온도입니다.")
    if mode == "외출":
        return BOILER_CMD_GOOUT, [], {"operationMode": 4}
    if mode == "반복예약":
        if not valid_cycle(current):
            raise HomeAssistantError("이 방에 저장된 반복예약 시간을 확인할 수 없습니다.")
        # Merge exactly one change into this room's fresh preflight response.
        expected = {"operationMode": 7, HOUR: current[HOUR], MINUTE: current[MINUTE]}
        if cycle is not None:
            key, option = cycle
            if key not in CYCLE_OPTIONS or option not in CYCLE_OPTIONS[key]:
                raise HomeAssistantError("지원하지 않는 반복예약 값입니다.")
            expected[key] = CYCLE_OPTIONS[key][option]
        return BOILER_CMD_TIME_CYCLE, [expected[HOUR], expected[MINUTE]], expected
    temp = current["insideTemperatureSetting"] if value is None else value
    bounds = boiler.temperature_range("inside")
    if (type(temp) not in (int, float) or not math.isfinite(temp) or not bounds
            or not bounds[0] <= temp <= bounds[1] or temp % boiler.step_for("inside") != 0):
        raise HomeAssistantError("이 방의 설정 온도 범위와 조절 간격을 확인하세요.")
    return BOILER_CMD_INSIDE, [boiler.encode_for("inside", temp)], {
        "operationMode": 5, "insideTemperatureSetting": temp,
    }


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


@dataclass
class _Pipeline:
    # asyncio.Lock is FIFO. The caller owns the work; no background writer
    # survives a timeout or a cancelled HA service invocation.
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    waiting: int = 0
    generation: int = 0
    active: dict[str, Any] | None = None
    last: dict[str, Any] | None = None


class RoomControl:
    """One outstanding action per boiler. Read before and after a single write."""

    def __init__(self, coordinator: NavienSmartCoordinator) -> None:
        self.coordinator = coordinator
        self.pending: dict[str, asyncio.Queue] = {}
        self.blocked: set[str] = set()
        self._pipelines: dict[str, _Pipeline] = {}
        self._sequence = 0
        self._closed = False

    def close(self) -> None:
        """Stop the old entry from sending commands after a reload."""
        self._closed = True
        for queue in self.pending.values():
            queue.put_nowait(None)

    def status(self, key: str) -> dict[str, Any]:
        """A snapshot, never a reference to a mutable trace or a device ID."""
        pipe = self._pipelines.get(key)
        active = pipe.active if pipe else None
        last = pipe.last if pipe else None
        return {
            "phase": "blocked" if key in self.blocked else (
                active["result"] if active else "queued" if pipe and pipe.waiting else "idle"
            ),
            "active_request_id": active["request_id"] if active else None,
            "active_room": active["room"] if active else None,
            "active_action": active["action"] if active else None,
            "waiting": pipe.waiting if pipe else 0,
            "queue_timeout_seconds": QUEUE_TIMEOUT,
            "last_command": dict(last) if last else None,
        }

    def _notify(self) -> None:
        # Local progress is not a successful device refresh.
        if not self._closed:
            self.coordinator.async_update_listeners()

    def enabled(self, boiler: BoilerDevice) -> bool:
        return extended_control(self.coordinator, boiler)

    def on_message(self, device_id: str, body: dict) -> None:
        queue = self.pending.get(device_id)
        if queue is None:
            return
        payload = body.get("payload")
        response = payload.get("response") if isinstance(payload, dict) else None
        if str(body.get("topic", "")).endswith("controlfail"):
            queue.put_nowait(None)
        elif isinstance(response, dict) and isinstance(response.get("status"), list):
            queue.put_nowait(response["status"])

    def _check(self, boiler: BoilerDevice, count: int) -> None:
        c = self.coordinator
        live = c.boilers.get(boiler.device_id)
        if (self._closed or live is None or not self.enabled(live) or not live.available or not c.mqtt_connected
                or not c.mqtt_client_id or not count or room_count(live) != count
                or live.feature != boiler.feature or live.raw.get("deviceSeq") != boiler.raw.get("deviceSeq")
                or set(live.rooms) != set(range(1, count + 1))):
            raise HomeAssistantError("각방 제어 옵션, 연결 또는 방 목록을 확인하세요.")

    async def change(self, boiler: BoilerDevice, room: int, mode: str,
                     value: float | None = None, *, cycle: tuple[str, str] | None = None) -> None:
        c = self.coordinator
        key = boiler.device_id
        count = room_count(boiler)
        loop = asyncio.get_running_loop()
        arrived = loop.time()
        deadline = arrived + QUEUE_TIMEOUT
        pipe = self._pipelines.setdefault(key, _Pipeline())
        generation = pipe.generation
        self._sequence += 1
        valid_room = type(room) is int and 1 <= room <= count
        action = {HOUR: "반복 간격", MINUTE: "가동 시간"}.get(cycle[0]) if cycle else None
        trace: dict[str, Any] = {
            "model": NRM35_MODEL, "request_id": self._sequence,
            "room": room if valid_room else None,
            "action": action or ("설정 온도" if value is not None else "난방 모드"),
            "requested_at": _now(), "result": "queued", "sent": False,
            "ahead": pipe.waiting + int(pipe.active is not None),
            "behind_request_id": pipe.active["request_id"] if pipe.active else None,
        }
        # Record requests *before* any admission checks. Never log arbitrary
        # inputs, exception strings, topics, or account/device identifiers.
        if mode in MODES.values():
            trace["preset"] = mode
        if cycle and cycle[1] in CYCLE_OPTIONS.get(cycle[0], {}):
            trace["requested_value"] = cycle[1]
        elif type(value) in (int, float) and 10 <= value <= 40:
            trace["requested_value"] = value
        c.boiler_commands.append(trace)
        del c.boiler_commands[:-BOILER_KEEP_MESSAGES]
        acquired = waiting = False
        try:
            if not count:
                trace.update(result="rejected", error="unsupported_device")
                raise HomeAssistantError("보일러 모델과 각방 기능 정보를 확인하세요.")
            if not valid_room:
                trace.update(result="rejected", error="invalid_room")
                raise HomeAssistantError("존재하지 않는 방입니다.")
            if key in self.blocked:
                trace.update(result="blocked", blocked=True, error="previous_unconfirmed")
                raise HomeAssistantError("이전 결과가 불확실합니다. 실제 각방 상태 확인 후 통합을 다시 불러오세요.")
            self._check(boiler, count)
            pipe.waiting += 1
            waiting = True
            if trace["ahead"]:
                self._notify()
            try:
                async with asyncio.timeout_at(deadline):
                    await pipe.lock.acquire()
                    acquired = True
            except TimeoutError:
                pass
            pipe.waiting -= 1
            waiting = False
            # A busy event loop can wake both the lock and its deadline.
            if not acquired or loop.time() >= deadline:
                trace.update(result="expired", error="queue_timeout")
                raise HomeAssistantError("명령 대기 시간 60초가 지나 전송하지 않았습니다.")
            if self._closed:
                trace.update(result="cancelled", error="unloaded")
                raise HomeAssistantError("통합이 종료되어 대기 중인 요청을 취소했습니다.")
            if key in self.blocked or generation != pipe.generation:
                trace.update(result="blocked", error="previous_unconfirmed" if key in self.blocked
                             else "previous_failed", blocked=True)
                raise HomeAssistantError("앞선 명령을 확인할 수 없어 대기 중인 요청을 취소했습니다.")
            pipe.active = trace
            trace.update(result="preflight", started_at=_now(),
                         wait_ms=round((loop.time() - arrived) * 1000))
            self._check(boiler, count)
            self._notify()
            await self._execute(boiler, room, mode, value, cycle, count, trace)
        except asyncio.CancelledError:
            trace.update(result="cancelled", error="caller_cancelled")
            raise
        except HomeAssistantError:
            if "error" not in trace:
                trace.update(result="rejected", error="unavailable_or_changed")
            raise
        except Exception:
            trace.update(result="failed", error="internal_error")
            raise
        finally:
            if waiting:
                pipe.waiting -= 1
            elapsed = round((loop.time() - arrived) * 1000)
            trace.setdefault("wait_ms", elapsed)
            trace.update(finished_at=_now(), total_ms=elapsed)
            if pipe.active is trace:
                if trace["result"] not in ("confirmed", "unchanged"):
                    # Invalidate only requests already waiting. An uncertain
                    # write additionally locks out future actions until reload.
                    pipe.generation += 1
                    if trace["sent"]:
                        self.blocked.add(key)
                        trace["blocked"] = True
                pipe.active = None
            if acquired:
                pipe.lock.release()
            pipe.last = trace
            self._notify()

    async def _execute(self, boiler: BoilerDevice, room: int, mode: str,
                       value: float | None, cycle: tuple[str, str] | None,
                       count: int, trace: dict[str, Any]) -> None:
        c = self.coordinator
        key = boiler.device_id
        queue = self.pending[key] = asyncio.Queue()

        async def read() -> None:
            self._check(boiler, count)
            trace["status_reads"] = trace.get("status_reads", 0) + 1
            await c.api.async_boiler_request(c.home_seq, boiler.raw, c.mqtt_client_id, BOILER_REQ_STATUS)

        async def snapshot(baseline: Rooms | None = None) -> Rooms:
            while True:
                raw = await queue.get()
                if self._closed:
                    trace.update(result="cancelled", error="unloaded")
                    raise HomeAssistantError("통합을 종료했습니다.")
                if raw is None:
                    trace["error"] = "controlfail"
                    raise HomeAssistantError("보일러가 제어 요청을 거절했습니다.")
                # A partial broadcast can already reveal an unintended change.
                # Only a full list, however, can confirm success.
                if baseline is not None:
                    for row in raw:
                        i = row.get("ordering") if isinstance(row, dict) else None
                        if type(i) is not int or i not in baseline:
                            raise HomeAssistantError("응답의 방 번호를 확인할 수 없습니다.")
                        for k in CHECK_KEYS:
                            if i == room and k in expected and expected[k] != baseline[i].get(k):
                                continue
                            if k in row and baseline[i].get(k) != row[k]:
                                trace["error"] = "unexpected_change"
                                raise HomeAssistantError("다른 방이나 요청 외 설정이 바뀌었습니다. 조절기를 확인하세요.")
                result = full_status(raw, count)
                if result is not None:
                    return result
                trace["partial_reports"] = trace.get("partial_reports", 0) + 1

        try:
            async with asyncio.timeout(READ_TIMEOUT):
                await read()
                before = await snapshot()
            self._check(boiler, count)
            try:
                command, params, expected = plan(boiler, before[room], mode, value, cycle)
            except HomeAssistantError:
                trace["error"] = "invalid_setting_or_mode"
                raise
            if all(before[room].get(k) == v for k, v in expected.items()):
                trace["result"] = "unchanged"
                return
            if not queue.empty():
                trace["error"] = "preflight_changed"
                raise HomeAssistantError("조회 중 상태가 바뀌었습니다. 다시 확인하세요.")
            # No fallback to an unaddressed, all-room command.
            # Keep a short outcome record without device IDs, account data or topics.
            trace.update(mode=command[0], result="sending")
            self._notify()
            trace.update(sent=True, sent_at=_now())
            async with asyncio.timeout(CONFIRM_TIMEOUT):
                await c.api.async_boiler_request(
                    c.home_seq, boiler.raw, c.mqtt_client_id, ("control", "res", command[1]),
                    mode=command[0], param=params, room=boiler.room_bits(room),
                )
                trace["result"] = "awaiting_status"
                self._notify()
                asked = False
                while True:
                    if not asked:
                        try:
                            async with asyncio.timeout(READBACK_DELAY):
                                after = await snapshot(before)
                        except TimeoutError:
                            await read()
                            asked = True
                            continue
                    else:
                        after = await snapshot(before)
                    self._check(boiler, count)
                    if queue.empty() and all(after[room].get(k) == v for k, v in expected.items()):
                        trace["result"] = "confirmed"
                        return
                    trace["result"] = "status_mismatch"
                    self._notify()
                    if not asked:
                        await read()
                        asked = True
        except (TimeoutError, NavienSmartError) as err:
            trace["error"] = "timeout" if isinstance(err, TimeoutError) else "api_error"
            if not trace["sent"]:
                message = "전체 방 상태를 받지 못해 명령을 보내지 않았습니다."
            elif trace["result"] == "status_mismatch":
                message = "전체 방 상태가 도착했지만 요청값과 다릅니다. 조절기를 확인하세요."
            else:
                message = "제어 결과가 불확실합니다. 재전송하지 말고 각방 조절기를 확인하세요."
            if trace["result"] != "status_mismatch":
                trace["result"] = "failed"
            raise HomeAssistantError(message) from err
        except HomeAssistantError:
            trace.setdefault("error", "status_validation")
            if trace["result"] != "cancelled":
                trace["result"] = "rejected"
            raise
        finally:
            self.pending.pop(key, None)
