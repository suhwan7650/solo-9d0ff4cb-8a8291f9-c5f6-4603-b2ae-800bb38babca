"""读超时取证自测：按时应答、丢读应答、应答迟到、待确认后补查、跨连接同事务号。"""
from __future__ import annotations

import asyncio
import struct

import httpx

from app.config import MeterConfig, Settings
from app.main import create_app


async def _sim_trace(client, meter_id: str, **params) -> list[dict]:
    assert (await client.get(f"/simulators/{meter_id}/state")).status_code == 200
    ctrl = client.app.state.drill.get_meter(meter_id).cfg.control_url
    async with httpx.AsyncClient(timeout=5) as http:
        r = await http.get(ctrl + "/control/trace", params=params)
        assert r.status_code == 200
        return r.json()["records"]


async def test_evidence_on_time_ok(evidence_client, sims):
    r = await evidence_client.post("/evidence", json={
        "meter_id": "meter-a", "response_deadline_ms": 1000})
    assert r.status_code == 201
    ev = r.json()
    assert ev["status"] == "confirmed"
    assert ev["station_id"] == 1
    gw = ev["gateway"]
    assert gw["connected"] is True
    assert gw["request_sent"] is True
    assert gw["response_state"] == "ok"
    assert gw["on_time"] is True
    assert gw["serial"] == "PMTR0001"
    assert gw["round_trip_ms"] >= 0
    trace = ev["meter_trace"]
    assert trace["state"] == "confirmed"
    assert len(trace["records"]) == 1
    rec = trace["records"][0]
    assert rec["transaction_id"] == ev["transaction_id"]
    assert rec["peer_port"] == gw["local_port"]          # 认准这一笔连接
    assert rec["response_state"] == "sent"
    assert rec["function"] == 0x03
    assert rec["kind"] == "read_serial"
    # 只发出一笔请求：样表总共只收到 1 个请求
    assert sims[0].sim.counters.requests_received == 1


async def test_evidence_dropped_read_confirms_request_received(evidence_client, sims):
    r = await evidence_client.post("/simulators/meter-a/faults",
                                   json={"drop_read_responses": True})
    assert r.status_code == 200

    r = await evidence_client.post("/evidence", json={
        "meter_id": "meter-a", "response_deadline_ms": 300,
        "trace_settle_ms": 100})
    assert r.status_code == 201
    ev = r.json()
    gw = ev["gateway"]
    assert gw["connected"] is True
    assert gw["request_sent"] is True
    assert gw["response_received"] is False
    assert gw["on_time"] is False
    assert gw["response_state"] == "timeout"
    trace = ev["meter_trace"]
    assert trace["state"] == "confirmed"
    rec = trace["records"][0]
    assert rec["response_state"] == "dropped"
    assert rec["kind"] == "read_serial"
    assert sims[0].sim.counters.dropped_read_responses == 1


async def test_evidence_late_answer_cannot_change_gateway_verdict(evidence_client, sims):
    r = await evidence_client.post("/simulators/meter-a/faults",
                                   json={"read_response_delay_s": 0.8})
    assert r.status_code == 200

    r = await evidence_client.post("/evidence", json={
        "meter_id": "meter-a", "response_deadline_ms": 250,
        "trace_settle_ms": 1200})
    assert r.status_code == 201
    ev_id = r.json()["id"]
    gw_before = r.json()["gateway"]
    assert gw_before["on_time"] is False
    assert gw_before["response_state"] == "timeout"

    # 迟到的应答落进了样表记录，但补查只补充样表侧事实
    await asyncio.sleep(1.2)
    r = await evidence_client.post(f"/evidence/{ev_id}/lookup")
    assert r.status_code == 200
    ev = r.json()
    assert ev["gateway"]["on_time"] is False                 # 不改成成功
    assert ev["gateway"]["response_state"] == "timeout"      # 超时仍是超时
    trace = ev["meter_trace"]
    assert trace["state"] == "confirmed"
    rec = trace["records"][0]
    assert rec["response_state"] == "sent"
    assert rec["delay_ms"] == 800.0
    # 补查没有重发请求：样表请求计数未增加
    assert sims[0].sim.counters.requests_received == 1


async def test_evidence_trace_pending_then_lookup_resolves(evidence_client, sims):
    r = await evidence_client.post("/simulators/meter-a/faults",
                                   json={"read_response_delay_s": 1.0})
    assert r.status_code == 200

    r = await evidence_client.post("/evidence", json={
        "meter_id": "meter-a", "response_deadline_ms": 250,
        "trace_settle_ms": 150})
    assert r.status_code == 201
    ev = r.json()
    ev_id = ev["id"]
    assert ev["gateway"]["response_state"] == "timeout"
    assert ev["gateway"]["on_time"] is False
    # 取证当下样表已收到请求，但应答还在延迟窗口内 -> 待确认
    assert ev["status"] == "pending_confirmation"
    assert ev["meter_trace"]["state"] == "pending_confirmation"
    assert ev["meter_trace"]["records"][0]["response_state"] == "pending"

    # 延迟期满后凭编号补查：样表记录落定，仍不重发
    await asyncio.sleep(1.1)
    r = await evidence_client.post(f"/evidence/{ev_id}/lookup")
    ev = r.json()
    assert ev["status"] == "confirmed"
    assert ev["gateway"]["on_time"] is False
    assert ev["gateway"]["response_state"] == "timeout"
    assert ev["meter_trace"]["lookup"] is True
    assert ev["meter_trace"]["records"][0]["response_state"] == "sent"
    assert sims[0].sim.counters.requests_received == 1


async def test_same_transaction_id_across_connections_is_disambiguated(
        evidence_client, sims):
    """巡检/另一笔试读用了相同事务号：按连接+事务号+时间窗认准本笔。"""
    TID = 4242

    r = await evidence_client.post("/evidence", json={
        "meter_id": "meter-a", "response_deadline_ms": 800,
        "transaction_id": TID})
    ev1 = r.json()
    assert ev1["gateway"]["response_state"] == "ok"

    # 模拟另一笔"巡检"读数：另开连接、故意用相同事务号与站号
    reader, writer = await asyncio.open_connection(
        "127.0.0.1", sims[0].modbus_port)
    pdu = struct.pack(">BHH", 0x03, 0, 4)
    writer.write(struct.pack(">HHHB", TID, 0, len(pdu) + 1, 1) + pdu)
    await writer.drain()
    await reader.readexactly(7)
    await reader.readexactly(9)
    writer.close()
    await writer.wait_closed()

    r = await evidence_client.post("/evidence", json={
        "meter_id": "meter-a", "response_deadline_ms": 800,
        "transaction_id": TID})
    ev2 = r.json()
    assert ev1["gateway"]["local_port"] != ev2["gateway"]["local_port"]

    # 样表侧同事务号共有 3 笔（两次取证 + 一笔巡检），来自 3 个不同连接
    records = await _sim_trace(evidence_client, "meter-a",
                               transaction_id=TID, kind="read_serial", limit=100)
    assert len(records) == 3
    assert len({rec["peer_port"] for rec in records}) == 3

    # 每笔取证补查后只认自己那条
    for ev in (ev1, ev2):
        r = await evidence_client.post(f"/evidence/{ev['id']}/lookup")
        out = r.json()
        assert len(out["meter_trace"]["records"]) == 1
        assert out["meter_trace"]["records"][0]["peer_port"] == ev["gateway"]["local_port"]
        assert out["meter_trace"]["records"][0]["transaction_id"] == TID
    # 三次请求之外没有重发
    assert sims[0].sim.counters.requests_received == 3


async def test_evidence_rejected_while_change_paused(evidence_client, sims):
    r = await evidence_client.post("/simulators/meter-a/faults",
                                   json={"new_id_silent_seconds": 5.0})
    assert r.status_code == 200
    r = await evidence_client.post("/changes", json={
        "meter_id": "meter-a", "new_station_id": 7, "verify_window_s": 0.5})
    assert r.json()["status"] == "pending_verification"

    r = await evidence_client.post("/evidence", json={
        "meter_id": "meter-a", "response_deadline_ms": 500})
    assert r.status_code == 409
    assert "换号" in r.json()["detail"]
    r = await evidence_client.post("/meters/meter-a/sample")
    assert r.status_code == 409


async def test_evidence_trace_unavailable_marks_pending_not_error(sims):
    """样表控制口不可达：取证本身仍成功返回，样表侧证据标待确认。"""
    app = create_app(Settings(
        meters=(MeterConfig(id="meter-a", host="127.0.0.1", port=sims[0].modbus_port,
                            station_id=1, control_url="http://127.0.0.1:1"),),
        sample_interval_s=60.0, bus_timeout_s=0.4))
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test") as http:
            r = await http.post("/evidence", json={
                "meter_id": "meter-a", "response_deadline_ms": 800})
            assert r.status_code == 201
            ev = r.json()
            assert ev["gateway"]["response_state"] == "ok"
            assert ev["gateway"]["on_time"] is True
            assert ev["status"] == "pending_confirmation"
            assert ev["meter_trace"]["state"] == "pending_confirmation"
            assert "查询失败" in ev["meter_trace"]["reason"]

            # 补查同样不重发请求
            r = await http.post(f"/evidence/{ev['id']}/lookup")
            assert r.status_code == 200
            ev2 = r.json()
            assert ev2["gateway"]["response_state"] == "ok"
            assert ev2["gateway"]["on_time"] is True
            assert ev2["status"] == "pending_confirmation"


async def test_evidence_unknown_and_unreachable(sims):
    # 未知表 -> 404
    app = create_app(Settings(
        meters=(MeterConfig(id="meter-a", host="127.0.0.1", port=sims[0].modbus_port,
                            station_id=1,
                            control_url=f"http://127.0.0.1:{sims[0].control_port}"),
               MeterConfig(id="dead", host="127.0.0.1", port=1,
                            station_id=99, control_url="http://127.0.0.1:9")),
        sample_interval_s=60.0, bus_timeout_s=0.4))
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test") as http:
            r = await http.post("/evidence", json={
                "meter_id": "nope", "response_deadline_ms": 500})
            assert r.status_code == 404

            # 连接建立不了：网关如实报未连上，样表侧不适用，不重发
            r = await http.post("/evidence", json={
                "meter_id": "dead", "response_deadline_ms": 500})
            ev = r.json()
            assert ev["gateway"]["connected"] is False
            assert ev["gateway"]["request_sent"] is False
            assert ev["gateway"]["response_state"] == "unreachable"
            assert ev["meter_trace"]["state"] == "not_applicable"
            assert ev["status"] == "not_applicable"

            r = await http.post(f"/evidence/{ev['id']}/lookup")
            assert r.status_code == 200
            ev2 = r.json()
            assert ev2["gateway"]["response_state"] == "unreachable"
            assert ev2["meter_trace"]["state"] == "not_applicable"

            # 未知取证编号 -> 404
            r = await http.get("/evidence/EV-9999")
            assert r.status_code == 404
            r = await http.post("/evidence/EV-9999/lookup")
            assert r.status_code == 404
