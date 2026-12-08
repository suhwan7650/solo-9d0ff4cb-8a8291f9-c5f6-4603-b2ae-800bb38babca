"""Modbus TCP 客户端封装（pymodbus 异步客户端 + 取证用原始 TCP 探针）。

普通调用使用 pymodbus 短连接 + 单次尝试（retries=0），保证演练语义确定：
- BusTimeout      已发出请求但应答超时（含"写已生效但应答丢失"）
- BusUnreachable  TCP 连接都建立不了
- BusError        其它总线错误（含 Modbus 异常应答）

取证探针（probe_serial）不走 pymodbus，而是自己开一条 TCP 连接、自己指定事务号，
从而能准确知道"这一笔"的三个身份要素：本地端口（样表看到的是对端端口）+ 事务号 +
发送时间。应答超时后连接可短暂保持，允许样表迟到的应答落进收发记录。
"""
from __future__ import annotations

import asyncio
import secrets
import struct
import time

from pymodbus.client import AsyncModbusTcpClient
from pymodbus.exceptions import ModbusException

SERIAL_ADDR, SERIAL_REGS = 0, 4   # 保持寄存器：8 字符序列号
STATION_ADDR = 10                 # 保持寄存器：站号
READING_ADDR, READING_REGS = 0, 3  # 输入寄存器：流量/压力/温度

FC_READ_HOLDING = 0x03


class BusError(Exception):
    """网关与表通信失败。"""


class BusTimeout(BusError):
    """请求已发出，应答未回来。"""


class BusUnreachable(BusError):
    """TCP 连接失败。"""


async def _call(host: str, port: int, timeout: float, op):
    client = AsyncModbusTcpClient(host, port=port, timeout=timeout, retries=0)
    try:
        ok = await client.connect()
        if not ok or not client.connected:
            raise BusUnreachable(f"无法连接 {host}:{port}")
        resp = await op(client)
        if getattr(resp, "isError", lambda: True)():
            raise BusError(f"Modbus 异常应答: {resp}")
        return resp
    except (BusUnreachable, BusError):
        raise
    except ModbusException as exc:
        msg = str(exc)
        if "No response received" in msg:
            raise BusTimeout(f"{host}:{port} 不应答") from exc
        if "Not connected" in msg or "Connection" in type(exc).__name__:
            raise BusUnreachable(msg) from exc
        raise BusError(msg) from exc
    except (OSError, asyncio.TimeoutError) as exc:
        raise BusUnreachable(str(exc)) from exc
    finally:
        client.close()


def _decode_serial(regs: list[int]) -> str:
    raw = b"".join(r.to_bytes(2, "big") for r in regs)
    return raw.decode("ascii", "replace").strip()


async def read_serial(host: str, port: int, station_id: int, timeout: float) -> str:
    resp = await _call(host, port, timeout, lambda c: c.read_holding_registers(
        SERIAL_ADDR, count=SERIAL_REGS, device_id=station_id))
    return _decode_serial(resp.registers)


async def read_reading(host: str, port: int, station_id: int, timeout: float) -> dict:
    resp = await _call(host, port, timeout, lambda c: c.read_input_registers(
        READING_ADDR, count=READING_REGS, device_id=station_id))
    flow, pressure, temp = resp.registers
    return {"flow": flow / 10.0, "pressure": pressure / 100.0, "temperature": temp / 10.0}


async def write_station_id(host: str, port: int, station_id: int, new_id: int, timeout: float) -> None:
    await _call(host, port, timeout, lambda c: c.write_register(
        STATION_ADDR, new_id, device_id=station_id))


def _decode_registers(regs: list[int]) -> str:
    raw = b"".join(r.to_bytes(2, "big") for r in regs)
    return raw.decode("ascii", "replace").strip()


async def probe_serial(host: str, port: int, station_id: int, *,
                       timeout: float, response_grace: float = 0.0,
                       transaction_id: int | None = None) -> dict:
    """取证探针：读一次序列号，精确记录连接/事务号/收发时序。

    与 pymodbus 普通调用的区别：
    - 事务号由调用方指定（或本函数随机生成并回传），样表记录里可凭它认这笔；
    - 返回本地端口（样表侧 peer_port），同一事务号重复出现时也能区分连接；
    - 应答超时后连接再保持 response_grace 秒，让迟到的应答仍能被样表记下
      （迟到的包不会改变本次判定）。
    """
    tid = transaction_id if transaction_id is not None else secrets.randbelow(0xFFFE) + 1
    local_port: int | None = None
    sent_at_ms = int(time.time() * 1000)
    result: dict = {
        "host": host, "port": port, "station_id": station_id,
        "transaction_id": tid, "local_port": None,
        "connected": False, "connect_error": None,
        "request_sent": False,
        "response_state": "not_sent",   # not_sent|timeout|exception|ok|unreachable
        "response_received": False,
        "on_time": None,                # 应答是否在应答时限内到达
        "round_trip_ms": None,
        "error": None,
        "sent_at_ms": sent_at_ms,
        "response_at_ms": None,
        "serial": None,
        "late_response_window_ms": None,
    }
    writer: asyncio.StreamWriter | None = None
    try:
        # 连接建立也受应答时限约束，避免黑洞地址把取证接口挂住
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port), timeout=timeout)
        result["connected"] = True
        local_port = writer.get_extra_info("sockname")[1]
        result["local_port"] = local_port

        pdu = struct.pack(">BHH", FC_READ_HOLDING, SERIAL_ADDR, SERIAL_REGS)
        frame = struct.pack(">HHHB", tid, 0, len(pdu) + 1, station_id) + pdu
        writer.write(frame)
        await writer.drain()
        t0 = time.monotonic()
        sent_at_ms = int(time.time() * 1000)
        result["request_sent"] = True
        result["sent_at_ms"] = sent_at_ms

        try:
            hdr = await asyncio.wait_for(reader.readexactly(7), timeout=timeout)
            r_tid, r_pid, r_len, r_uid = struct.unpack(">HHHB", hdr)
            body = await asyncio.wait_for(reader.readexactly(r_len - 1),
                                          timeout=timeout)
            elapsed_ms = (time.monotonic() - t0) * 1000
            result["response_received"] = True
            result["on_time"] = True
            result["response_at_ms"] = int(time.time() * 1000)
            result["round_trip_ms"] = round(elapsed_ms, 1)
            if r_tid != tid:
                result["response_state"] = "error"
                result["error"] = f"事务号不匹配：期望 {tid}，收到 {r_tid}"
            elif r_uid != station_id:
                result["response_state"] = "error"
                result["error"] = f"站号不匹配：期望 {station_id}，收到 {r_uid}"
            elif body and body[0] & 0x80:
                result["response_state"] = "exception"
                result["error"] = f"Modbus 异常应答 code={body[1] if len(body) > 1 else '?'}"
            else:
                count = body[1] if len(body) > 1 else 0
                words = list(struct.unpack(">" + "H" * (count // 2), body[2:2 + count]))
                result["serial"] = _decode_registers(words)
                result["response_state"] = "ok"
        except asyncio.TimeoutError:
            result["response_state"] = "timeout"
            result["on_time"] = False
            result["error"] = "应答未在时限内到达"
            if response_grace > 0:
                # 保持连接，等迟到的应答——只用于让样表记下它，不改判定
                result["late_response_window_ms"] = round(response_grace * 1000, 1)
                try:
                    await asyncio.wait_for(reader.readexactly(1),
                                           timeout=response_grace)
                    result["late_response_observed"] = True
                except (asyncio.TimeoutError, asyncio.IncompleteReadError,
                        ConnectionError, OSError):
                    result["late_response_observed"] = False
        return result
    except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError) as exc:
        result["response_state"] = "unreachable"
        result["error"] = str(exc) or type(exc).__name__
        result["connect_error"] = type(exc).__name__
        return result
    finally:
        if writer is not None:
            writer.close()
            try:
                await writer.wait_closed()
            except (OSError, asyncio.TimeoutError):
                pass
