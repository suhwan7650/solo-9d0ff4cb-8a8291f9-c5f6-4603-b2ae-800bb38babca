"""本地样例表：asyncio Modbus TCP 服务器 + HTTP 故障注入控制口。

寄存器模型
----------
保持寄存器 (FC 0x03 读, FC 0x06 写):
  0..3  序列号，8 个 ASCII 字符，每寄存器 2 字符，如 "PMTR0001"
  10    站号 (1..247)，可写；写成功后本表改用新站号应答

输入寄存器 (FC 0x04 读):
  0     流量 x10
  1     压力 x100
  2     温度 x10

故障注入（HTTP 控制口）：
  drop_write_responses    写站号已生效，但不回写应答（客户端看到的只是超时）
  new_id_silent_seconds   改号后 N 秒内新站号不应答（模拟核验超时）
  old_id_linger           改号后旧站号仍继续应答（证据冲突，阻断提交）
  drop_read_responses     读请求已收到，但故意不回应答
  read_response_delay_s   读应答延迟 N 秒发出（可模拟"应答迟到"）

逐请求收发记录
--------------
每收到一个 Modbus TCP 请求（无论本表是否应答），都在内存环形日志里记一笔：
连接号、对端地址/端口、事务号、站号、功能码、寄存器范围、收到时间，
以及处理结果（sent / exception / dropped / silent / send_failed / pending）。
控制口 `GET /control/trace` 可查询这些记录；网关用"连接（源端口）+ 事务号 +
时间窗"锁定某一笔，因此巡检或另一笔取证用了相同事务号也不会认错。
"""
from __future__ import annotations

import asyncio
import logging
import math
import os
import struct
import time
from collections import deque
from dataclasses import asdict, dataclass

from fastapi import FastAPI, Query
from pydantic import BaseModel


class FaultsUpdate(BaseModel):
    drop_write_responses: bool | None = None
    new_id_silent_seconds: float | None = None
    old_id_linger: bool | None = None
    drop_read_responses: bool | None = None
    read_response_delay_s: float | None = None


class ResetRequest(BaseModel):
    station_id: int | None = None

SERIAL_ADDR = 0          # 4 个保持寄存器 = 8 字符序列号
SERIAL_REGS = 4
STATION_ADDR = 10        # 站号保持寄存器
READING_ADDR = 0         # 3 个输入寄存器
READING_REGS = 3

EX_ILLEGAL_FUNCTION = 0x01
EX_ILLEGAL_ADDRESS = 0x02
EX_ILLEGAL_VALUE = 0x03

TRACE_CAPACITY = 512

log = logging.getLogger("meter-sim")


@dataclass
class Faults:
    drop_write_responses: bool = False
    new_id_silent_seconds: float = 0.0
    old_id_linger: bool = False
    drop_read_responses: bool = False
    read_response_delay_s: float = 0.0


@dataclass
class Counters:
    requests_received: int = 0
    requests_answered: int = 0
    station_writes: int = 0
    dropped_write_responses: int = 0
    dropped_read_responses: int = 0
    delayed_read_responses: int = 0


@dataclass
class PduOutcome:
    """一个请求的处理结果；应答动作由 TCP 层执行并写入收发记录。"""
    kind: str
    resp: bytes | None = None
    delay_s: float = 0.0
    reason: str | None = None       # silent / dropped 的原因
    drop_reason: str | None = None  # 故障注入导致的主动丢弃
    address: int | None = None
    quantity: int | None = None


class MeterSim:
    """一台样例表：只应答当前站号，其余站号静默（如同真实总线）。"""

    def __init__(self, meter_id: str, serial: str, station_id: int):
        self.meter_id = meter_id
        self.serial = (serial + " " * 8)[:8]
        self.station_id = station_id
        self.old_station_id: int | None = None
        self.faults = Faults()
        self.counters = Counters()
        self._silent_until = 0.0
        self.trace: deque[dict] = deque(maxlen=TRACE_CAPACITY)
        self._trace_seq = 0
        self._conn_seq = 0

    # ---------------- 寄存器 ----------------
    def _serial_regs(self) -> list[int]:
        b = self.serial.encode("ascii")
        return [(b[i] << 8) | b[i + 1] for i in range(0, 8, 2)]

    @staticmethod
    def _reading_regs() -> list[int]:
        t = time.monotonic()
        flow = 120.0 + 30.0 * math.sin(t / 15.0)
        pressure = 4.2 + 0.3 * math.sin(t / 20.0)
        temp = 22.0 + 2.0 * math.sin(t / 30.0)
        return [int(flow * 10) & 0xFFFF, int(pressure * 100) & 0xFFFF, int(temp * 10) & 0xFFFF]

    def _holding(self, addr: int) -> int | None:
        if SERIAL_ADDR <= addr < SERIAL_ADDR + SERIAL_REGS:
            return self._serial_regs()[addr - SERIAL_ADDR]
        if addr == STATION_ADDR:
            return self.station_id
        return None

    @staticmethod
    def _input(addr: int) -> int | None:
        if READING_ADDR <= addr < READING_ADDR + READING_REGS:
            return MeterSim._reading_regs()[addr - READING_ADDR]
        return None

    # ---------------- 请求分类与收发记录 ----------------
    @staticmethod
    def _classify(pdu: bytes) -> tuple[str, int | None, int | None]:
        if not pdu:
            return "malformed", None, None
        fc = pdu[0]
        try:
            if fc in (0x03, 0x04):
                addr, qty = struct.unpack(">HH", pdu[1:5])
                if fc == 0x03 and addr == SERIAL_ADDR and qty == SERIAL_REGS:
                    return "read_serial", addr, qty
                return ("read_holding" if fc == 0x03 else "read_input"), addr, qty
            if fc == 0x06:
                addr, _value = struct.unpack(">HH", pdu[1:5])
                return ("write_station" if addr == STATION_ADDR else "write_holding",
                        addr, None)
        except struct.error:
            return "malformed", None, None
        return "other", None, None

    def _begin_trace(self, connection_id: int, peer, tid: int, uid: int,
                     pdu: bytes) -> dict:
        kind, addr, qty = self._classify(pdu)
        self._trace_seq += 1
        peer_ip, peer_port = (peer if peer else ("?", "?"))[:2]
        entry = {
            "seq": self._trace_seq,
            "connection_id": connection_id,
            "peer_ip": peer_ip,
            "peer_port": peer_port,
            "transaction_id": tid,
            "unit_id": uid,
            "function": pdu[0] if pdu else None,
            "kind": kind,
            "address": addr,
            "quantity": qty,
            "received_at_ms": int(time.time() * 1000),
            "response_state": "pending",   # pending|sent|exception|dropped|silent|send_failed
            "response_reason": None,
            "delay_ms": 0,
            "sent_at_ms": None,
            "settled_at_ms": None,
        }
        self.trace.append(entry)
        self.counters.requests_received += 1
        return entry

    @staticmethod
    def _settle(entry: dict, state: str, reason: str | None = None,
                sent: bool = False):
        entry["response_state"] = state
        entry["response_reason"] = reason
        entry["settled_at_ms"] = int(time.time() * 1000)
        if sent:
            entry["sent_at_ms"] = entry["settled_at_ms"]

    def trace_snapshot(self, limit: int = 50, peer_port: int | None = None,
                       transaction_id: int | None = None, kind: str | None = None,
                       since_ms: int | None = None, until_ms: int | None = None) -> list[dict]:
        out: list[dict] = []
        for rec in self.trace:
            if peer_port is not None and rec["peer_port"] != peer_port:
                continue
            if transaction_id is not None and rec["transaction_id"] != transaction_id:
                continue
            if kind is not None and rec["kind"] != kind:
                continue
            if since_ms is not None and rec["received_at_ms"] < since_ms:
                continue
            if until_ms is not None and rec["received_at_ms"] > until_ms:
                continue
            out.append(dict(rec))
        if limit > 0:
            out = out[-limit:]
        return out

    # ---------------- PDU 处理 ----------------
    async def handle_pdu(self, uid: int, pdu: bytes) -> PduOutcome:
        """计算应答；不负责延时/写回。返回 resp=None 表示本表不应答。"""
        now = time.monotonic()
        kind, addr, qty = self._classify(pdu)
        if not pdu:
            return PduOutcome(kind, bytes([0x80 | 0x03, EX_ILLEGAL_VALUE]))

        if uid == self.station_id:
            if now < self._silent_until:
                return PduOutcome(kind, reason="silent_window", address=addr, quantity=qty)
        elif (
            self.faults.old_id_linger
            and self.old_station_id is not None
            and uid == self.old_station_id
        ):
            pass  # 旧站号滞留，仍应答
        else:
            return PduOutcome(kind, reason="not_current_station", address=addr, quantity=qty)

        fc = pdu[0]
        if fc in (0x03, 0x04):
            if qty is None or not 1 <= qty <= 125:
                return PduOutcome(kind, bytes([fc | 0x80, EX_ILLEGAL_VALUE],
                                              ), address=addr, quantity=qty)
            getter = self._holding if fc == 0x03 else self._input
            regs = []
            for i in range(qty):
                v = getter(addr + i)
                if v is None:
                    return PduOutcome(kind, bytes([fc | 0x80, EX_ILLEGAL_ADDRESS]),
                                      address=addr, quantity=qty)
                regs.append(v)
            data = struct.pack(">" + "H" * len(regs), *regs)
            resp = bytes([fc, len(data)]) + data
            if self.faults.drop_read_responses:
                return PduOutcome(kind, None, reason="drop_read_responses",
                                  drop_reason="read_dropped",
                                  address=addr, quantity=qty)
            delay = max(0.0, self.faults.read_response_delay_s)
            return PduOutcome(kind, resp, delay_s=delay, address=addr, quantity=qty)

        if fc == 0x06:
            _addr, value = struct.unpack(">HH", pdu[1:5])
            if _addr != STATION_ADDR:
                return PduOutcome(kind, bytes([fc | 0x80, EX_ILLEGAL_ADDRESS]),
                                  address=_addr)
            if not 1 <= value <= 247:
                return PduOutcome(kind, bytes([fc | 0x80, EX_ILLEGAL_VALUE]),
                                  address=_addr)
            # 站号变更生效
            self.old_station_id = self.station_id
            self.station_id = value
            self.counters.station_writes += 1
            if self.faults.new_id_silent_seconds > 0:
                self._silent_until = now + self.faults.new_id_silent_seconds
            if self.faults.drop_write_responses:
                self.counters.dropped_write_responses += 1
                log.warning("station write applied (%s -> %s) but response dropped",
                            self.old_station_id, value)
                return PduOutcome(kind, None, reason="drop_write_responses",
                                  drop_reason="write_dropped", address=_addr)
            log.info("station write applied (%s -> %s)", self.old_station_id, value)
            return PduOutcome(kind, pdu, address=_addr)

        return PduOutcome(kind, bytes([fc | 0x80, EX_ILLEGAL_FUNCTION]))

    # ---------------- TCP 框架 ----------------
    async def handle_conn(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        peer = writer.get_extra_info("peername")
        self._conn_seq += 1
        connection_id = self._conn_seq
        log.debug("connection %s from %s", connection_id, peer)
        try:
            while True:
                hdr = await reader.readexactly(7)
                tid, pid, length, uid = struct.unpack(">HHHB", hdr)
                if pid != 0 or length < 2:
                    log.warning("bad MBAP from %s, closing", peer)
                    break
                pdu = await reader.readexactly(length - 1)
                entry = self._begin_trace(connection_id, peer, tid, uid, pdu)

                outcome = await self.handle_pdu(uid, pdu)

                if outcome.delay_s > 0:
                    entry["delay_ms"] = round(outcome.delay_s * 1000, 1)
                    self.counters.delayed_read_responses += 1
                    await asyncio.sleep(outcome.delay_s)

                if outcome.resp is None:
                    if outcome.drop_reason:
                        self._settle(entry, "dropped", outcome.reason)
                        if outcome.drop_reason == "read_dropped":
                            self.counters.dropped_read_responses += 1
                    else:
                        self._settle(entry, "silent", outcome.reason)
                    continue  # 不应答

                out = struct.pack(">HHHB", tid, 0, len(outcome.resp) + 1, uid) + outcome.resp
                try:
                    writer.write(out)
                    await writer.drain()
                except (ConnectionResetError, BrokenPipeError, OSError) as exc:
                    # 迟到的应答可能因客户端已关闭连接而发不出去；如实记录
                    self._settle(entry, "send_failed", str(exc))
                    continue
                is_exception = bool(outcome.resp[0] & 0x80)
                self._settle(entry, "exception" if is_exception else "sent", sent=True)
                if not is_exception and outcome.kind in (
                        "read_serial", "read_holding", "read_input"):
                    self.counters.requests_answered += 1
        except (asyncio.IncompleteReadError, ConnectionResetError):
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except (ConnectionResetError, BrokenPipeError, OSError):
                pass

    def state(self) -> dict:
        return {
            "meter_id": self.meter_id,
            "serial": self.serial.strip(),
            "station_id": self.station_id,
            "old_station_id": self.old_station_id,
            "silent_remaining_s": round(max(0.0, self._silent_until - time.monotonic()), 3),
            "faults": asdict(self.faults),
            "counters": asdict(self.counters),
            "trace_size": len(self.trace),
        }

    def reset(self, station_id: int | None = None):
        self.station_id = station_id if station_id is not None else self.station_id
        self.old_station_id = None
        self.faults = Faults()
        self.counters = Counters()
        self._silent_until = 0.0
        # 收发记录是设备侧日志，不随故障/计数复位清空


# ---------------- HTTP 控制口 ----------------
def make_control_app(sim: MeterSim):
    app = FastAPI(title=f"meter-sim {sim.meter_id}", docs_url=None)

    @app.get("/control/state")
    async def get_state():
        return sim.state()

    @app.post("/control/faults")
    async def set_faults(update: FaultsUpdate):
        for k, v in update.model_dump(exclude_none=True).items():
            setattr(sim.faults, k, v)
        return sim.state()

    @app.post("/control/reset")
    async def do_reset(req: ResetRequest | None = None):
        sim.reset(req.station_id if req else None)
        return sim.state()

    @app.get("/control/trace")
    async def get_trace(limit: int = Query(default=50, ge=1, le=TRACE_CAPACITY),
                        peer_port: int | None = None,
                        transaction_id: int | None = None,
                        kind: str | None = None,
                        since_ms: int | None = None,
                        until_ms: int | None = None):
        """逐请求收发记录（设备侧视角）。"""
        records = sim.trace_snapshot(limit=limit, peer_port=peer_port,
                                     transaction_id=transaction_id, kind=kind,
                                     since_ms=since_ms, until_ms=until_ms)
        return {"meter_id": sim.meter_id, "records": records,
                "trace_size": len(sim.trace)}

    return app


async def _serve():
    import uvicorn

    meter_id = os.environ.get("METER_ID", "meter-a")
    serial = os.environ.get("SERIAL", "PMTR0001")
    station_id = int(os.environ.get("STATION_ID", "1"))
    modbus_port = int(os.environ.get("MODBUS_PORT", "1502"))
    control_port = int(os.environ.get("CONTROL_PORT", "9001"))

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    sim = MeterSim(meter_id, serial, station_id)
    server = await asyncio.start_server(sim.handle_conn, "0.0.0.0", modbus_port)
    log.info("%s Modbus TCP on :%s station_id=%s serial=%s", meter_id, modbus_port, station_id, serial.strip())
    cfg = uvicorn.Config(make_control_app(sim), host="0.0.0.0", port=control_port, log_level="warning")
    await asyncio.gather(server.serve_forever(), uvicorn.Server(cfg).serve())


if __name__ == "__main__":
    asyncio.run(_serve())
