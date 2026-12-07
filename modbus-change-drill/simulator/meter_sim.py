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
"""
from __future__ import annotations

import asyncio
import logging
import math
import os
import struct
import time
from dataclasses import asdict, dataclass

from fastapi import FastAPI
from pydantic import BaseModel


class FaultsUpdate(BaseModel):
    drop_write_responses: bool | None = None
    new_id_silent_seconds: float | None = None
    old_id_linger: bool | None = None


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

log = logging.getLogger("meter-sim")


@dataclass
class Faults:
    drop_write_responses: bool = False
    new_id_silent_seconds: float = 0.0
    old_id_linger: bool = False


@dataclass
class Counters:
    requests_answered: int = 0
    station_writes: int = 0
    dropped_write_responses: int = 0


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

    # ---------------- PDU 处理 ----------------
    async def handle_pdu(self, uid: int, pdu: bytes) -> bytes | None:
        """返回应答 PDU；返回 None 表示不应答（客户端将超时）。"""
        now = time.monotonic()
        if uid == self.station_id:
            if now < self._silent_until:
                return None  # 新站号静默窗口
        elif (
            self.faults.old_id_linger
            and self.old_station_id is not None
            and uid == self.old_station_id
        ):
            pass  # 旧站号滞留，仍应答
        else:
            return None  # 非本表站号：静默

        fc = pdu[0]
        if fc in (0x03, 0x04):
            addr, qty = struct.unpack(">HH", pdu[1:5])
            if not 1 <= qty <= 125:
                return bytes([fc | 0x80, EX_ILLEGAL_VALUE])
            getter = self._holding if fc == 0x03 else self._input
            regs = []
            for i in range(qty):
                v = getter(addr + i)
                if v is None:
                    return bytes([fc | 0x80, EX_ILLEGAL_ADDRESS])
                regs.append(v)
            self.counters.requests_answered += 1
            data = struct.pack(">" + "H" * len(regs), *regs)
            return bytes([fc, len(data)]) + data

        if fc == 0x06:
            addr, value = struct.unpack(">HH", pdu[1:5])
            if addr != STATION_ADDR:
                return bytes([fc | 0x80, EX_ILLEGAL_ADDRESS])
            if not 1 <= value <= 247:
                return bytes([fc | 0x80, EX_ILLEGAL_VALUE])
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
                return None  # 丢应答：写已生效，客户端只看到超时
            log.info("station write applied (%s -> %s)", self.old_station_id, value)
            return pdu  # 正常回显

        return bytes([fc | 0x80, EX_ILLEGAL_FUNCTION])

    # ---------------- TCP 框架 ----------------
    async def handle_conn(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        peer = writer.get_extra_info("peername")
        log.debug("connection from %s", peer)
        try:
            while True:
                hdr = await reader.readexactly(7)
                tid, pid, length, uid = struct.unpack(">HHHB", hdr)
                if pid != 0 or length < 2:
                    log.warning("bad MBAP from %s, closing", peer)
                    break
                pdu = await reader.readexactly(length - 1)
                resp = await self.handle_pdu(uid, pdu)
                if resp is None:
                    continue  # 不应答
                out = struct.pack(">HHHB", tid, 0, len(resp) + 1, uid) + resp
                writer.write(out)
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionResetError):
            pass
        finally:
            writer.close()

    def state(self) -> dict:
        return {
            "meter_id": self.meter_id,
            "serial": self.serial.strip(),
            "station_id": self.station_id,
            "old_station_id": self.old_station_id,
            "silent_remaining_s": round(max(0.0, self._silent_until - time.monotonic()), 3),
            "faults": asdict(self.faults),
            "counters": asdict(self.counters),
        }

    def reset(self, station_id: int | None = None):
        self.station_id = station_id if station_id is not None else self.station_id
        self.old_station_id = None
        self.faults = Faults()
        self.counters = Counters()
        self._silent_until = 0.0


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
