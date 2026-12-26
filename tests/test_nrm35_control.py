"""Offline simulation only. Exercise entity → JSON → simulated MQTT, no credentials."""
from __future__ import annotations

import asyncio
from copy import deepcopy
import json
import sys
from types import SimpleNamespace

from harness import Report
from homeassistant.exceptions import HomeAssistantError
from navien_smarthome import climate, nrm35, select, water_heater
from navien_smarthome.api import NavienSmartApi, NavienSmartError, NavienSmartApiError
from navien_smarthome.boiler import BoilerDevice
from navien_smarthome.const import CONF_NRM35_CONTROL, CONF_BOILER_CONTROL_EXPERIMENTAL, CODE_TOKEN_EXPIRED
from navien_smarthome.coordinator import NavienSmartCoordinator
from navien_smarthome.sensor import boiler_sensors

r = Report()
KEY = "A1B2C3D4E5F60011"
RAW = dict(deviceId=KEY, deviceSeq=7, serviceCode=100, modelCode="011",
           modelName="NRM-35D", mqttTopicKey="test", connected=1)
FEATURE = dict(roomCount=4, insideUse=2, gooutUse=2, insideTemperatureMin=10,
               insideTemperatureMax=40, insideTemperatureIncrementUnitType=0.5,
               timeCycleReservationUse=2, hotWaterTemperatureSettingUse=3,
               hotWaterTemperatureMin=30, hotWaterTemperatureMax=60)
ROOMS = [dict(ordering=i, operationMode=5 if i % 2 else 7, insideTemperature=20+i,
              insideTemperatureSetting=18.5+i, errorCode=0, hotWaterTemperatureSetting=45,
              timeCycleReservationSettingHour=i, timeCycleReservationSettingMinute=10)
         for i in range(1, 5)]


class Sim:
    def __init__(self, enabled=True):
        self.rooms = deepcopy(ROOMS)
        self.b = BoilerDevice(dict(RAW))
        self.b.apply_response({"feature": FEATURE, "status": deepcopy(self.rooms)})
        self.api = NavienSmartApi.__new__(NavienSmartApi)
        self.api._require_session = lambda: SimpleNamespace(user_seq=1)
        self.api._async_authed_request = self.post
        self.entry = SimpleNamespace(options={CONF_BOILER_CONTROL_EXPERIMENTAL: True},
                                     entry_id="test", async_on_unload=lambda x: None)
        if enabled:
            self.entry.options[CONF_NRM35_CONTROL] = True
        self.c = NavienSmartCoordinator(None, self.entry, self.api, 1)
        self.c.config_entry = self.entry
        self.entry.runtime_data = self.c
        self.c.boilers[KEY] = self.b
        self.c.data = {}
        self.c._async_push_update = lambda x: None
        self.c.async_update_listeners = lambda: None
        self.c._mqtt = SimpleNamespace(client_id="test", connected=True)
        self.writes, self.reads = [], []
        self.behavior = "ok"

    def emit(self, rooms):
        self.c._apply_boiler_message(KEY, {"payload": {"response": {"status": deepcopy(rooms)}}})

    async def post(self, method, path, **kwargs):
        assert method == 'POST' and path == '/devices/7/control'
        payload = json.loads(kwargs["raw_body"])["payload"]
        inner = payload["request"]
        assert "protocolVersion" not in payload and not {"command", "deviceType", "paramStr"} & inner.keys()
        if "mode" not in inner:
            self.reads.append(inner)
            assert "roomUseSetting" not in inner and inner["param"] == []
            if self.behavior == "no_data":
                return
            if self.behavior == "duplicate":
                self.emit([self.rooms[0]] * 4)
            else:
                self.emit(self.rooms[::-1])
            return
        assert kwargs["retry_auth"] is False
        self.writes.append(inner)
        if self.behavior == "rejected":
            self.c._apply_boiler_message(KEY, {"topic": "test/controlfail"})
            return
        if self.behavior == "silent":
            return
        assert "roomUseSetting" not in inner
        mask, *values = inner["param"]
        assert mask.count("1") == 1 and len(mask) == 8
        i = mask.index("1")
        row = self.rooms[i]
        if self.behavior == "partial_other":
            self.emit([{"ordering": (i+1) % 4 + 1, "operationMode": 4}])
        if self.behavior == "other":
            self.rooms[(i+1) % 4]["operationMode"] = 4
        if self.behavior == "water":
            row["hotWaterTemperatureSetting"] = 50
        mode = inner["mode"]
        row["operationMode"] = {"inside-heat": 5, "goout-on": 4, "time-cycle-reservation": 7}[mode]
        if mode == "inside-heat":
            row["insideTemperatureSetting"] = values[0]
        if mode == "time-cycle-reservation":
            if self.behavior != "ignore_cycle":
                row[nrm35.HOUR], row[nrm35.MINUTE] = values
            if self.behavior == "other_cycle":
                self.rooms[(i + 1) % 4][nrm35.MINUTE] = 40
            if self.behavior == "wrong_duration":
                row[nrm35.MINUTE] = 30
        if self.behavior == "partial":
            self.emit([row])
        else:
            self.emit(self.rooms)

    async def cycles(self):
        out = []
        await select.async_setup_entry(None, self.entry, out.extend)
        for e in out:
            e.coordinator = self.c
        return out

    async def entities(self):
        out = []
        await climate.async_setup_entry(None, self.entry, out.extend)
        await water_heater.async_setup_entry(None, self.entry, out.extend)
        for e in out:
            e.coordinator = self.c
        return out


async def rejected(call):
    try:
        await call
    except (HomeAssistantError, NavienSmartError):
        return True
    return False


async def queue_tests():
    """Exercise the real entity, coordinator, sensor and diagnostic paths offline."""
    from navien_smarthome.diagnostics import _boilers_view
    from navien_smarthome.sensor import Nrm35ControlSensor

    def status_sensor(s):
        sensors = [e for e in boiler_sensors(s.c, s.b) if isinstance(e, Nrm35ControlSensor)]
        assert len(sensors) == 1
        sensors[0].coordinator = s.c
        return sensors[0]

    async def start_partial():
        s = Sim()
        s.rooms[1][nrm35.HOUR] = 1
        s.emit(s.rooms)
        h, m = (await s.cycles())[2:4]
        sensor = status_sensor(s)
        states = []
        s.c.async_update_listeners = lambda: states.append(sensor.native_value)
        s.behavior = "partial"
        first = asyncio.create_task(h.async_select_option("2시간마다"))
        await asyncio.sleep(0)
        assert not first.done() and h.current_option == "2시간마다"
        s.behavior = "ok"
        return s, h, m, sensor, states, first

    r.ok(nrm35.QUEUE_TIMEOUT == 60, "대기 한도 기본값 60초")
    nrm35.READBACK_DELAY = 0.5
    nrm35.CONFIRM_TIMEOUT = 1
    s, h, m, sensor, states, first = await start_partial()
    restore = asyncio.create_task(h.async_select_option("1시간마다"))
    await asyncio.sleep(0)
    view = _boilers_view(s.c)
    active = view["devices"][0]["command_queue"]
    r.ok(active["phase"] == "awaiting_status" and active["active_room"] == 2
         and active["waiting"] == 1 and active["queue_timeout_seconds"] == 60
         and len(s.writes) == len(s.reads) == 1, "방1 부분 응답 시 복원은 전송 없이 대기")
    r.ok("방1" in sensor.native_value and "대기 1건" in sensor.native_value
         and sensor.native_value == (await s.entities())[0].extra_state_attributes["control_status"],
         "센서와 기존 온도조절기에 같은 진행 상태 표시")
    s.emit(s.rooms)
    await asyncio.gather(first, restore)
    traces = s.c.boiler_commands
    r.ok([w["param"] for w in s.writes] == [["01000000", 2, 10], ["01000000", 1, 10]]
         and len(s.reads) == 2 and h.current_option == "1시간마다" and m.current_option == "10분 가동",
         "방1 2시간 → 즉시 복원 1시간, 한 번씩 전송하고 가동 시간 유지")
    r.ok([t["result"] for t in traces] == ["confirmed", "confirmed"]
         and traces[0]["partial_reports"] == 1 and traces[1]["ahead"] == 1
         and traces[0]["finished_at"] <= traces[1]["started_at"]
         and traces[0]["request_id"] != traces[1]["request_id"]
         and all(t["sent"] and t["requested_at"] <= t["sent_at"] <= t["finished_at"]
                 and 0 <= t["wait_ms"] <= t["total_ms"] for t in traces),
         "요청·시작·전송·종료 시각, 대기시간, 부분 응답 기록")
    r.ok(view["commands"][1]["behind_request_id"] == active["active_request_id"]
         and active["active_request_id"] == traces[0]["request_id"], "이전 명령과 후속 요청 연결")
    r.ok(view["commands"][1]["result"] == "queued" and not view["commands"][1]["sent"]
         and view["commands"][0]["result"] == "awaiting_status", "내보낸 진단 사본은 변경되지 않음")
    r.ok(all(any(label in state for state in states) for label in
             ("상태 조회 중", "전송 중", "응답 확인 중", "대기 1건", "반영 완료"))
         and sensor.extra_state_attributes["waiting"] == 0
         and sensor.extra_state_attributes["phase"] == "idle", "각 처리 단계와 대기 해제 알림")
    s, h, m, sensor, states, first = await start_partial()
    pending = [asyncio.create_task(call) for call in (
        m.async_select_option("30분 가동"), s.c.nrm35.change(s.b, 1, "실내난방", 22.5),
        h.async_select_option("4시간마다"), h.async_select_option("4시간마다"))]
    await asyncio.sleep(0)
    r.ok(sensor.extra_state_attributes["waiting"] == 4, "다른 방과 예약 항목을 한 보일러에서 순서대로 처리")
    s.emit(s.rooms)
    await asyncio.gather(first, *pending)
    r.ok([x["param"] for x in s.writes] == [["01000000", 2, 10], ["01000000", 2, 30],
          ["10000000", 22.5], ["01000000", 4, 30]] and len(s.reads) == 5
          and s.c.boiler_commands[-1]["result"] == "unchanged" and not s.c.boiler_commands[-1]["sent"],
          "FIFO 순서, 직전 간격·가동 시간 유지, 중복 명령 미전송")
    s, h, m, sensor, states, first = await start_partial()
    nrm35.QUEUE_TIMEOUT = 0.01
    try:
        r.ok(await rejected(h.async_select_option("1시간마다")), "기한이 지난 대기 요청 만료")
    finally:
        nrm35.QUEUE_TIMEOUT = 60
    expired = s.c.boiler_commands[-1]
    r.ok(not expired["sent"] and expired["error"] == "queue_timeout"
         and expired["result"] == "expired" and "started_at" not in expired
         and sensor.extra_state_attributes["waiting"] == 0, "만료 사유 기록과 대기열 제거")
    s.emit(s.rooms)
    await first
    await m.async_select_option("20분 가동")
    r.ok(len(s.reads) == len(s.writes) == 2 and s.writes[-1]["param"] == ["01000000", 2, 20],
         "만료된 요청은 나중에도 전송하지 않음")
    s, h, m, sensor, states, first = await start_partial()
    second = asyncio.create_task(h.async_select_option("1시간마다"))
    third = asyncio.create_task(m.async_select_option("20분 가동"))
    await asyncio.sleep(0)
    second.cancel()
    await asyncio.gather(second, return_exceptions=True)
    s.emit(s.rooms)
    await asyncio.gather(first, third)
    r.ok(len(s.writes) == 2 and s.writes[-1]["param"] == ["01000000", 2, 20]
         and s.c.boiler_commands[1]["result"] == "cancelled" and not s.c.boiler_commands[1]["sent"],
         "중간 대기 취소 후 다음 명령만 실행")
    s, h, m, sensor, states, first = await start_partial()
    switch = asyncio.create_task(s.c.nrm35.change(s.b, 2, "외출"))
    edit = asyncio.create_task(m.async_select_option("30분 가동"))
    await asyncio.sleep(0)
    s.emit(s.rooms)
    await asyncio.gather(first, switch)
    r.ok(await rejected(edit) and s.rooms[1]["operationMode"] == 4 and len(s.writes) == 2
         and s.c.boiler_commands[-1]["error"] == "invalid_setting_or_mode"
         and not s.c.boiler_commands[-1]["sent"], "대기 중 외출 전환 뒤 오래된 예약 편집은 전송하지 않음")
    for fault in ("controlfail", "unexpected_change", "cancel", "unload"):
        s, h, m, sensor, states, first = await start_partial()
        waiter = asyncio.create_task(h.async_select_option("1시간마다"))
        await asyncio.sleep(0)
        if fault == "controlfail":
            s.c.nrm35.on_message(KEY, {"topic": "test/controlfail"})
        elif fault == "unexpected_change":
            s.rooms[2]["operationMode"] = 4
            s.emit(s.rooms)
        elif fault == "cancel":
            first.cancel()
        else:
            s.c.nrm35.close()
        results = await asyncio.gather(first, waiter, return_exceptions=True)
        r.ok(all(isinstance(x, (HomeAssistantError, asyncio.CancelledError)) for x in results)
             and len(s.writes) == len(s.reads) == 1 and KEY in s.c.nrm35.blocked
             and not s.c.nrm35.pending and "제어 차단" in sensor.native_value
             and s.c.boiler_commands[0]["blocked"] and not s.c.boiler_commands[1]["sent"]
             and s.c.boiler_commands[1]["error"] == ("unloaded" if fault == "unload" else "previous_unconfirmed"),
             f"{fault} 시 결과 미확정, 후속 전송 금지 및 차단 사유 기록")
    s, h, m, sensor, states, first = await start_partial()
    waiter = asyncio.create_task(m.async_select_option("30분 가동"))
    await asyncio.sleep(0)
    s.c._mqtt.connected = False
    s.emit(s.rooms)
    await asyncio.gather(first, waiter, return_exceptions=True)
    r.ok(len(s.writes) == 1 and KEY in s.c.nrm35.blocked
         and s.c.boiler_commands[-1]["error"] == "previous_unconfirmed",
         "응답 확인 중 연결 끊김은 후속 전송 차단")
    s, h, m, sensor, states, first = await start_partial()
    other = BoilerDevice(dict(RAW, deviceId="A1B2C3D4E5F60012", deviceSeq=8))
    other.apply_response({"feature": dict(FEATURE), "status": deepcopy(ROOMS)})
    s.c.boilers[other.device_id] = other
    request = s.api.async_boiler_request

    async def split(home, raw, client, command, **kwargs):
        if raw["deviceSeq"] == 8:
            assert not kwargs
            s.c.nrm35.on_message(other.device_id, {"payload": {"response": {"status": deepcopy(ROOMS)}}})
            return
        await request(home, raw, client, command, **kwargs)

    s.api.async_boiler_request = split
    await s.c.nrm35.change(other, 1, "실내난방", 19.5)
    r.ok(not first.done() and s.c.nrm35.status(other.device_id)["last_command"]["result"] == "unchanged",
         "보일러별 독립 실행과 응답 분리")
    s.emit(s.rooms)
    await first
    s = Sim()
    s.c._mqtt.connected = False
    for _ in range(nrm35.BOILER_KEEP_MESSAGES + 3):
        assert await rejected(s.c.nrm35.change(s.b, 2, "반복예약"))
    r.ok(len(s.c.boiler_commands) == nrm35.BOILER_KEEP_MESSAGES
         and all(not t["sent"] and t["error"] == "unavailable_or_changed" for t in s.c.boiler_commands)
         and KEY not in json.dumps(s.c.boiler_commands), "연결 끊김 기록, 기록 개수 제한, 식별자 미포함")


async def main():
    nrm35.READ_TIMEOUT = nrm35.CONFIRM_TIMEOUT = 0.1
    nrm35.READBACK_DELAY = 0.005
    s = Sim(False)
    r.ok(not await s.cycles(), "옵션 꺼짐 시 예약 제어 없음")
    s = Sim()
    cs = await s.cycles()
    r.ok(len(cs) == 8 and len({e._attr_unique_id for e in cs}) == 8, "각 방마다 독립된 간격과 가동 시간")
    r.ok(cs[2].current_option == "2시간마다" and cs[3].current_option == "10분 가동"
         and cs[0].current_option is None, "반복예약 방의 설정 표시")
    r.ok(await rejected(cs[0].async_select_option("1시간마다")) and not s.reads, "실내난방을 예약으로 임의 전환하지 않음")
    for i in range(4):
        s.rooms[i]["operationMode"] = 7
        s.emit(s.rooms)
        before = deepcopy(s.rooms)
        h, m = cs[2*i:2*i+2]
        await h.async_select_option("24시간마다")
        await m.async_select_option("50분 가동")
        mask = "0"*i + "1" + "0"*(7-i)
        before[i].update({nrm35.HOUR: 24, nrm35.MINUTE: 50})
        r.ok(s.writes[-2]["param"] == [mask, 24, 10] and s.writes[-1]["param"] == [mask, 24, 50]
             and before == s.rooms and h.current_option == "24시간마다" and m.current_option == "50분 가동",
             f"방 번호 {i+1} 예약값 변경, 다른 방과 온수 유지")
    s.rooms[1][nrm35.MINUTE] = 20
    await cs[2].async_select_option("1시간마다")
    r.ok(s.writes[-1]["param"] == ["01000000", 1, 20], "다른 항목은 새로 읽은 값을 사용")
    count = len(s.writes)
    await cs[2].async_select_option("1시간마다")
    for idx, option in [(2, "25시간마다"), (2,"0시간마다"), (3,"15분 가동"), (3,"60분 가동")]:
        r.ok(await rejected(cs[idx].async_select_option(option)), f"범위 밖 차단 {option}")
    s.rooms[1]["operationMode"] = 4
    r.ok(await rejected(cs[3].async_select_option("30분 가동")) and len(s.writes) == count,
         "프리셋 외부 변경, 중복, 비정상 요청 시 전송하지 않음")
    for behavior in ("ignore_cycle","wrong_duration","other_cycle"):
        s = Sim()
        s.behavior = behavior
        cs = await s.cycles()
        r.ok(await rejected(cs[2].async_select_option("3시간마다")) and KEY in s.c.nrm35.blocked
             and len(s.writes) == 1, f"예약 불일치 후 잠금 {behavior}")
    s = Sim()
    s.b.feature["timeCycleReservationUse"] = 1
    r.ok(not await s.cycles(), "예약 미지원 시 선택기 없음")
    s = Sim(False)
    basic = await s.entities()
    r.ok(len(basic) == 4 and len(boiler_sensors(s.c, s.b)) == 13 and not await s.cycles(),
         "공식 실험 옵션만 켜면 기본 온도조절기 4개, 센서 13개, 예약 선택기 없음")
    s.entry.options[CONF_BOILER_CONTROL_EXPERIMENTAL] = False
    r.ok(not await s.entities() and not await s.cycles(), "두 설정을 끄면 조회 전용")
    r.ok(await rejected(s.c.nrm35.change(s.b, 1, "외출")) and not s.reads, "옵션 꺼짐")
    s = Sim()
    es = await s.entities()
    r.ok([e._attr_name for e in es] == ["거실 난방", "방1 난방", "방2 난방", "방3 난방"], "4개 방만 생성, 온수 제어 없음")
    ids = [e._attr_unique_id for e in basic]
    r.ok([e._attr_unique_id for e in es] == ids and len(await s.cycles()) == 8,
         "두 옵션을 켜도 기존 온도조절기 ID 유지, 예약 선택기 8개")
    s.entry.options[CONF_BOILER_CONTROL_EXPERIMENTAL] = False
    r.ok([e._attr_unique_id for e in await s.entities()] == ids and len(await s.cycles()) == 8,
         "기존 확장판 옵션 단독 사용 지원")
    for off in (1, 10):
        inactive = Sim()
        inactive.rooms[0]["operationMode"] = off
        r.ok(await rejected(inactive.c.nrm35.change(inactive.b, 1, "실내난방", 20))
             and not inactive.writes, "새로 조회한 상태가 꺼짐·온수 전용이면 전송 금지")
    r.ok(es[0].hvac_action is None, "실내난방 모드만으로 점화 상태를 추정하지 않음")
    r.ok(es[1].preset_mode == "반복예약" and es[1].target_temperature is None, "예약방 표시")
    r.ok(es[0].current_temperature == 21 and es[0].target_temperature == 19.5, "실온/설정 온도 구분")
    s.rooms[0]["insideTemperatureSetting"] = 14.5
    s.emit(s.rooms)
    baseline = deepcopy(s.rooms)
    await es[0].async_set_temperature(temperature=15.0)
    r.ok(s.writes[-1]["param"] == ["10000000", 15.0] and es[0].target_temperature == 15.0
         and s.rooms[1:] == baseline[1:], "거실 모의 시험 14.5 → 15.0℃, 다른 방 유지")
    await es[0].async_set_temperature(temperature=14.5)
    r.ok(s.writes[-1]["param"] == ["10000000", 14.5] and s.rooms == baseline,
         "거실 설정 모의 복원, 전체 설정 일치")
    r.ok([x["result"] for x in s.c.boiler_commands] == ["confirmed", "confirmed"]
         and KEY not in repr(s.c.boiler_commands), "확인한 명령의 익명 진단 기록")
    for e, mask in zip(es, ["10000000", "01000000", "00100000", "00010000"]):
        await e.async_set_temperature(temperature=23.5)
        sent = s.writes[-1]
        r.ok((sent["mode"], sent["param"]) == ("inside-heat", [mask, 23.5])
             and e.target_temperature == 23.5, f"{e._attr_name} 23.5℃, {mask} (역순 수신)")
    await es[1].async_set_preset_mode("외출")
    r.ok(s.writes[-1]["param"] == ["01000000"] and es[1].preset_mode == "외출", "외출")
    await es[1].async_set_preset_mode("반복예약")
    r.ok(s.writes[-1]["param"] == ["01000000", 2, 10] and es[1].preset_mode == "반복예약", "해당 방의 저장값만 사용")
    await es[1].async_set_preset_mode("실내난방")
    r.ok(s.writes[-1]["param"] == ["01000000", 23.5], "실내난방 복귀")
    count = len(s.writes)
    await es[1].async_set_temperature(temperature=23.5)
    r.ok(count == len(s.writes), "이미 일치하면 재전송하지 않음")
    for t in (9, 41, 20.1, float("nan"), float("inf"), True, "21", None):
        r.ok(await rejected(es[0].async_set_temperature(temperature=t)), f"잘못된 온도 {t} 거절")
    r.ok(await rejected(es[0].async_set_hvac_mode("off")), "전체 전원 금지")
    r.ok(await rejected(es[0].async_set_preset_mode("온돌난방")), "미지원 모드 금지")
    s.rooms[0]["timeCycleReservationSettingHour"] = 0
    r.ok(await rejected(es[0].async_set_preset_mode("반복예약")), "잘못된 예약 차단")
    r.ok(len(s.writes) == count, "거절한 요청은 쓰기 없음")
    for bad in (None, "00000000", "11000000", "0000", "1000000x"):
        r.ok(await rejected(s.api.async_boiler_request(1, RAW, "test", ("control","res",33554437),
                                                     mode="inside-heat", param=[20.5], room=bad)), f"방 선택 오류 {bad} 차단")
    for behavior in ("other", "partial_other", "rejected", "water", "silent", "duplicate", "no_data"):
        s = Sim()
        s.behavior = behavior
        r.ok(await rejected(s.c.nrm35.change(s.b, 1, "외출")), f"{behavior} 성공으로 간주하지 않음")
        if behavior == "silent":
            trace = s.c.boiler_commands[-1]
            r.ok(trace["result"] == "status_mismatch" and trace["error"] == "timeout"
                 and trace["blocked"], "미반영과 무응답을 구분해 기록")
        if behavior in ("duplicate", "no_data"):
            r.ok(not s.writes and not s.c.nrm35.blocked, "사전 확인 실패 시 쓰기 없음")
        else:
            r.ok(await rejected(s.c.nrm35.change(s.b, 3, "외출")) and len(s.writes) == 1, "후속 명령 차단")
    s = Sim()
    s.behavior = "partial"
    await s.c.nrm35.change(s.b, 4, "외출")
    r.ok(len(s.reads) == 2 and len(s.writes) == 1, "부분 응답은 상태만 재조회")
    s = Sim()
    s.c._mqtt.connected = False
    r.ok(await rejected(s.c.nrm35.change(s.b, 1, "외출")) and not s.reads, "오프라인 차단")
    s = Sim()
    s.behavior = "no_data"
    task = asyncio.create_task(s.c.nrm35.change(s.b, 1, "외출"))
    await asyncio.sleep(0)
    waiter = asyncio.create_task(s.c.nrm35.change(s.b, 2, "외출"))
    await asyncio.sleep(0)
    r.ok(not waiter.done() and len(s.reads) == 1, "동시 변경은 앞선 조회가 끝날 때까지 대기")
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass
    r.ok(await rejected(waiter) and not s.c.nrm35.pending and not s.writes, "취소 후 대기 명령 정리")
    for n in (0, 5, 9, True):
        r.ok(await rejected(s.c.nrm35.change(s.b, n, "외출")) and not s.writes, f"없는 방 {n} 차단")
    s = Sim()
    s.b.feature["gooutUse"] = 1
    s.b.feature["timeCycleReservationUse"] = 1
    es = await s.entities()
    r.ok(es[0]._attr_preset_modes == ["실내난방"], "기기가 지원하는 모드만 표시")
    r.ok(await rejected(es[0].async_set_preset_mode("외출")) and not s.reads, "미지원 외출 차단")
    s.b.feature["roomCount"] = 9
    r.ok(not await s.entities(), "선택 가능한 방 수 초과 시 생성 금지")

    s = Sim()
    del s.api._async_authed_request
    s.api._require_session = lambda: SimpleNamespace(user_seq=1, access_token="fake")
    attempts = []

    async def expired(*args, **kwargs):
        attempts.append(1)
        raise NavienSmartApiError(CODE_TOKEN_EXPIRED, "test")

    s.api._async_request = expired
    r.ok(await rejected(s.api.async_boiler_request(1, RAW, "test", ("control", "res", 33554437),
                        mode="inside-heat", param=[21.5], room="10000000"))
         and len(attempts) == 1, "인증 만료 후 제어 재전송 금지")


    await queue_tests()


asyncio.run(main())
sys.exit(r.finish())
