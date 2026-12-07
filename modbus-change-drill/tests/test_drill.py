"""换号演练自测：正常提交、丢应答、核验超时+只读复查、占用退回、并发采样。"""
from __future__ import annotations

import asyncio

import pytest

NEW_ID = 7


async def test_meters_listed_and_sample(client):
    r = await client.get("/meters")
    assert r.status_code == 200
    meters = {m["id"]: m for m in r.json()}
    assert set(meters) == {"meter-a", "meter-b"}
    assert meters["meter-a"]["station_id"] == 1
    assert meters["meter-a"]["sampling"] == "active"

    r = await client.post("/meters/meter-a/sample")
    assert r.status_code == 200
    body = r.json()
    assert body["serial"] == "PMTR0001"
    assert set(body["reading"]) == {"flow", "pressure", "temperature"}
    assert body["elapsed_ms"] >= 0

    # 后台采样器在跑
    await asyncio.sleep(0.4)
    r = await client.get("/meters/meter-a")
    assert r.json()["last_reading"] is not None


async def test_happy_path_commit(client, sims):
    r = await client.post("/changes", json={"meter_id": "meter-a", "new_station_id": NEW_ID})
    assert r.status_code == 201
    ch = r.json()
    assert ch["status"] == "committed"
    assert ch["write_response"] == "ok"
    assert ch["evidence"]["old_id_silent"] is True
    assert ch["evidence"]["new_id_serial"] == "PMTR0001"

    r = await client.get("/meters/meter-a")
    assert r.json()["station_id"] == NEW_ID
    assert r.json()["sampling"] == "active"

    sim_a = sims[0].sim
    assert sim_a.station_id == NEW_ID
    assert sim_a.counters.station_writes == 1

    # 新号上采样正常
    r = await client.post("/meters/meter-a/sample")
    assert r.status_code == 200
    assert r.json()["station_id"] == NEW_ID


async def test_occupied_station_rejected_and_meter_keeps_sampling(client, sims):
    # 新号被 meter-b 占用 -> 退回
    r = await client.post("/changes", json={"meter_id": "meter-a", "new_station_id": 2})
    assert r.status_code == 409
    assert "占用" in r.json()["detail"]

    # 新号与当前站号相同 -> 退回
    r = await client.post("/changes", json={"meter_id": "meter-a", "new_station_id": 1})
    assert r.status_code == 409

    # 原表照常采样，样表未收到任何写
    r = await client.get("/meters/meter-a")
    assert r.json()["sampling"] == "active"
    assert r.json()["station_id"] == 1
    assert sims[0].sim.counters.station_writes == 0
    r = await client.post("/meters/meter-a/sample")
    assert r.status_code == 200


async def test_lost_write_response_still_commits(client, sims):
    # 注入故障：写已生效但应答丢失
    r = await client.post("/simulators/meter-a/faults",
                          json={"drop_write_responses": True})
    assert r.status_code == 200
    assert r.json()["faults"]["drop_write_responses"] is True

    r = await client.post("/changes", json={"meter_id": "meter-a", "new_station_id": NEW_ID})
    assert r.status_code == 201
    ch = r.json()
    assert ch["write_response"] == "timeout"          # 应答丢了
    assert ch["status"] == "committed"                # 但证据充分，仍提交
    assert ch["evidence"]["old_id_silent"] is True
    assert ch["evidence"]["new_id_serial"] == "PMTR0001"

    sim_a = sims[0].sim
    assert sim_a.counters.dropped_write_responses == 1
    assert sim_a.counters.station_writes == 1
    r = await client.get("/meters/meter-a")
    assert r.json()["station_id"] == NEW_ID


async def test_verify_timeout_pending_then_readonly_recheck(client, sims):
    sim_a = sims[0].sim
    # 注入故障：改号后新号静默 2 秒 -> 核验窗口内证据不足
    r = await client.post("/simulators/meter-a/faults",
                          json={"new_id_silent_seconds": 2.0})
    assert r.status_code == 200

    r = await client.post("/changes", json={
        "meter_id": "meter-a", "new_station_id": NEW_ID, "verify_window_s": 0.6})
    assert r.status_code == 201
    ch = r.json()
    assert ch["status"] == "pending_verification"
    assert ch["evidence"]["new_id_serial"] is None
    assert ch["evidence"]["old_id_silent"] is True
    change_id = ch["id"]

    # 本表采样已暂停
    r = await client.get("/meters/meter-a")
    assert r.json()["sampling"] == "paused"
    assert r.json()["active_change_id"] == change_id
    r = await client.post("/meters/meter-a/sample")
    assert r.status_code == 409

    # 核验未结束时，另一台表的采样可提交，响应含读数与耗时
    r = await client.post("/meters/meter-b/sample")
    assert r.status_code == 200
    body = r.json()
    assert body["serial"] == "PMTR0002"
    assert set(body["reading"]) == {"flow", "pressure", "temperature"}
    assert body["elapsed_ms"] >= 0

    # 静默期内复查：仍待核验，且复查只读（写计数不变）
    writes_before = sim_a.counters.station_writes
    r = await client.post(f"/changes/{change_id}/recheck")
    assert r.json()["status"] == "pending_verification"
    assert sim_a.counters.station_writes == writes_before

    # 静默期过后复查：提交，恢复采样；全程只写过一次站号
    await asyncio.sleep(2.2)
    r = await client.post(f"/changes/{change_id}/recheck")
    ch = r.json()
    assert ch["status"] == "committed"
    assert ch["evidence"]["rechecks"] == 2
    assert sim_a.counters.station_writes == writes_before == 1

    r = await client.get("/meters/meter-a")
    assert r.json()["station_id"] == NEW_ID
    assert r.json()["sampling"] == "active"


async def test_old_id_lingers_blocks_commit_until_cleared(client, sims):
    sim_a = sims[0].sim
    # 注入故障：改号后旧号仍应答 -> 证据冲突
    r = await client.post("/simulators/meter-a/faults", json={"old_id_linger": True})
    assert r.status_code == 200

    r = await client.post("/changes", json={
        "meter_id": "meter-a", "new_station_id": NEW_ID, "verify_window_s": 0.6})
    ch = r.json()
    assert ch["status"] == "pending_verification"
    assert ch["evidence"]["old_id_silent"] is False
    change_id = ch["id"]

    # 复查仍不过（旧号还在应答），且只读
    r = await client.post(f"/changes/{change_id}/recheck")
    assert r.json()["status"] == "pending_verification"
    assert sim_a.counters.station_writes == 1

    # 故障清除后复查 -> 提交
    await client.post("/simulators/meter-a/faults", json={"old_id_linger": False})
    r = await client.post(f"/changes/{change_id}/recheck")
    assert r.json()["status"] == "committed"
    assert sim_a.counters.station_writes == 1


async def test_second_change_rejected_while_pending(client, sims):
    await client.post("/simulators/meter-a/faults",
                      json={"new_id_silent_seconds": 5.0})
    r = await client.post("/changes", json={
        "meter_id": "meter-a", "new_station_id": NEW_ID, "verify_window_s": 0.5})
    assert r.json()["status"] == "pending_verification"

    r = await client.post("/changes", json={"meter_id": "meter-a", "new_station_id": 8})
    assert r.status_code == 409
    assert sims[0].sim.counters.station_writes == 1


async def test_unknown_meter_and_change(client):
    r = await client.post("/changes", json={"meter_id": "nope", "new_station_id": 9})
    assert r.status_code == 404
    r = await client.post("/changes/CHG-9999/recheck")
    assert r.status_code == 404
    r = await client.post("/meters/nope/sample")
    assert r.status_code == 404
