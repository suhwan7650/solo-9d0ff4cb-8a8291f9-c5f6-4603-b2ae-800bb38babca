"""Modbus TCP 客户端封装（pymodbus 异步客户端）。

每次调用使用短连接 + 单次尝试（retries=0），保证演练语义确定：
- BusTimeout      已发出请求但应答超时（含"写已生效但应答丢失"）
- BusUnreachable  TCP 连接都建立不了
- BusError        其它总线错误（含 Modbus 异常应答）
"""
from __future__ import annotations

import asyncio

from pymodbus.client import AsyncModbusTcpClient
from pymodbus.exceptions import ModbusException

SERIAL_ADDR, SERIAL_REGS = 0, 4   # 保持寄存器：8 字符序列号
STATION_ADDR = 10                 # 保持寄存器：站号
READING_ADDR, READING_REGS = 0, 3  # 输入寄存器：流量/压力/温度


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
