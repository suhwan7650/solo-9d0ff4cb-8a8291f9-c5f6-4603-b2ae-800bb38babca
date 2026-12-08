"""自测环境：进程内起两台样表（Modbus TCP + 控制口）和网关 ASGI 应用。"""
from __future__ import annotations

import asyncio
import logging
import socket
import sys
from dataclasses import dataclass
from pathlib import Path

import httpx
import pytest
import uvicorn

logging.getLogger("pymodbus").setLevel(logging.WARNING)

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "simulator"))
sys.path.insert(0, str(ROOT / "gateway"))

import meter_sim  # noqa: E402
from app.config import MeterConfig, Settings  # noqa: E402
from app.main import create_app  # noqa: E402


def _free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


@dataclass
class RunningSim:
    sim: meter_sim.MeterSim
    modbus_port: int
    control_port: int
    server: asyncio.AbstractServer
    control: uvicorn.Server
    control_task: asyncio.Task


@pytest.fixture
async def sims():
    """两台样表：meter-a(站号1) 与 meter-b(站号2)。"""
    running: list[RunningSim] = []
    for meter_id, serial, sid in [("meter-a", "PMTR0001", 1), ("meter-b", "PMTR0002", 2)]:
        sim = meter_sim.MeterSim(meter_id, serial, sid)
        modbus_port, control_port = _free_port(), _free_port()
        server = await asyncio.start_server(sim.handle_conn, "127.0.0.1", modbus_port)
        control = uvicorn.Server(uvicorn.Config(
            meter_sim.make_control_app(sim), host="127.0.0.1",
            port=control_port, log_level="error"))
        task = asyncio.create_task(control.serve())
        for _ in range(100):
            if control.started:
                break
            await asyncio.sleep(0.02)
        running.append(RunningSim(sim, modbus_port, control_port, server, control, task))
    yield running
    for r in running:
        r.server.close()
        await r.server.wait_closed()
        r.control.should_exit = True
        await asyncio.wait_for(r.control_task, timeout=5)


@pytest.fixture
async def client(sims):
    meters = tuple(
        MeterConfig(id=r.sim.meter_id, host="127.0.0.1", port=r.modbus_port,
                    station_id=r.sim.station_id,
                    control_url=f"http://127.0.0.1:{r.control_port}")
        for r in sims
    )
    settings = Settings(meters=meters, sample_interval_s=0.2,
                        verify_window_s=1.0, bus_timeout_s=0.4)
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://test") as http:
            yield http


@pytest.fixture
async def evidence_client(sims):
    """关掉后台巡检（周期 60s）的网关实例：取证测试只看自己发出的请求。"""
    meters = tuple(
        MeterConfig(id=r.sim.meter_id, host="127.0.0.1", port=r.modbus_port,
                    station_id=r.sim.station_id,
                    control_url=f"http://127.0.0.1:{r.control_port}")
        for r in sims
    )
    settings = Settings(meters=meters, sample_interval_s=60.0,
                        verify_window_s=1.0, bus_timeout_s=0.4)
    app = create_app(settings)
    app.state.drill  # 确保网关状态在测试里可访问
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://test") as http:
            http.app = app  # type: ignore[attr-defined]
            yield http
