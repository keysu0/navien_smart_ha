"""Android 2.13.0 (2521) SmartTok 011 request shapes, reconstructed offline.

These are expectations from the UI and serializer paths, not captured traffic.
The test intercepts the final JSON, independently of the room simulator.
"""
from __future__ import annotations

import asyncio
import json
import sys
from types import SimpleNamespace

from harness import Report
from navien_smarthome.api import NavienSmartApi, NavienSmartError
from navien_smarthome.boiler import BoilerDevice
from navien_smarthome.const import (
    BOILER_CMD_GOOUT, BOILER_CMD_INSIDE, BOILER_CMD_TIME_CYCLE,
    BOILER_CMD_POWER_ON, BOILER_REQ_START, BOILER_REQ_STATUS,
)

r = Report()
DEVICE = {"deviceId": "A1B2C3D4E5F60011", "deviceSeq": 7, "modelCode": "011",
          "serviceCode": 100, "mqttTopicKey": "test"}
MASKS = ("10000000", "01000000", "00100000", "00010000",
         "00001000", "00000100", "00000010", "00000001")


async def test():
    api = NavienSmartApi.__new__(NavienSmartApi)
    api._require_session = lambda: SimpleNamespace(user_seq=9)
    posts = []

    async def intercept(method, path, **kwargs):
        assert (method, path) == ("POST", "/devices/7/control")
        posts.append(json.loads(kwargs["raw_body"]))

    api._async_authed_request = intercept

    async def send(command, mask, args, model="011"):
        return await api.async_boiler_request(
            1, {**DEVICE, "modelCode": model}, "demo", ("control", "res", command[1]),
            mode=command[0], param=args, room=mask,
        )

    for i, mask in enumerate(MASKS, 1):
        r.ok(BoilerDevice.room_bits(i) == mask, f"앱에서 선택한 {i}번 방과 일치")
    for cmd, room, args, expected in (
        (BOILER_CMD_INSIDE, 1, [15.0], ["10000000", 15.0]),
        (BOILER_CMD_INSIDE, 1, [14.5], ["10000000", 14.5]),
        (BOILER_CMD_GOOUT, 2, [], ["01000000"]),
        (BOILER_CMD_TIME_CYCLE, 4, [2, 10], ["00010000", 2, 10]),
        (BOILER_CMD_INSIDE, 8, [20], ["00000001", 20]),
    ):
        original = list(args)
        await send(cmd, MASKS[room - 1], args)
        payload = posts[-1]["payload"]
        inner = payload["request"]
        r.ok(set(inner) == {"macAddress", "additionalValue", "registerAt", "mode", "param"}
             and inner["mode"] == cmd[0] and json.dumps(inner["param"]) == json.dumps(expected),
             f"011 {cmd[0]} → {expected}")
        r.ok(args == original and payload["requestTopic"] == "cmd/011/roomcon-A1B2C3D4E5F6/control"
             and payload["responseTopic"] == "cmd/011/test/mobile-demo/res"
             and "protocolVersion" not in payload, "원본 인자와 011 전송 경로 유지")
    for request in (BOILER_REQ_START, BOILER_REQ_STATUS):
        await api.async_boiler_request(1, DEVICE, "demo", request)
        obj = posts[-1]["payload"]["request"]
        r.ok(obj["param"] == [] and "roomUseSetting" not in obj and "mode" not in obj,
             f"조회 {request[0]} 형식 유지")
    for cmd, room, args in (
        (BOILER_CMD_INSIDE, "11111111", [15.0]),
        (BOILER_CMD_INSIDE, "10000000", ["10000000", 15.0]),
        (BOILER_CMD_INSIDE, "10000000", ["01000000"]),
        (BOILER_CMD_INSIDE, "10000000", []),
        (BOILER_CMD_INSIDE, "10000000", [True]),
        (BOILER_CMD_INSIDE, "10000000", [15.25]),
        (BOILER_CMD_INSIDE, "10000000", [float("nan")]),
        (BOILER_CMD_GOOUT, "10000000", ["01000000"]),
        (BOILER_CMD_TIME_CYCLE, "10000000", [2]),
        (BOILER_CMD_TIME_CYCLE, "10000000", [2, 60]),
        (BOILER_CMD_TIME_CYCLE, "10000000", [2, 15]),
        (BOILER_CMD_TIME_CYCLE, "10000000", [25, 10]),
        (BOILER_CMD_TIME_CYCLE, "10000000", [True, 10]),
        (BOILER_CMD_POWER_ON, "10000000", []),
    ):
        length = len(posts)
        try:
            await send(cmd, room, args)
        except NavienSmartError:
            pass
        r.ok(len(posts) == length, f"잘못된 요청 전송 차단 {cmd[0]} {room} {args}")
    await send(BOILER_CMD_INSIDE, "01000000", [43.0], "120")
    hi = posts[-1]["payload"]["request"]
    r.ok(hi["roomUseSetting"] == "01000000" and hi["param"] == [43.0], "NRM-65D 형식 유지")
    await send(BOILER_CMD_INSIDE, None, [21.5], "002")
    single = posts[-1]["payload"]["request"]
    r.ok("roomUseSetting" not in single and single["param"] == [21.5], "NR-35D 형식 유지")


asyncio.run(test())
sys.exit(r.finish())
