"""FastAPI 网关：换号演练 API + 样表故障注入代理。"""
from __future__ import annotations

import logging
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from .config import Settings
from .drill import Drill, DrillError


class ChangeRequest(BaseModel):
    meter_id: str
    new_station_id: int = Field(ge=1, le=247)
    verify_window_s: float | None = Field(
        default=None, ge=0.5, le=60,
        description="核验窗口秒数；缺省用网关配置。调小可快速演示核验超时。")


class FaultsUpdate(BaseModel):
    drop_write_responses: bool | None = Field(
        default=None, description="写站号已生效但不回应答（客户端只见超时）")
    new_id_silent_seconds: float | None = Field(
        default=None, description="改号后新站号静默秒数（模拟核验超时）")
    old_id_linger: bool | None = Field(
        default=None, description="改号后旧站号仍应答（证据冲突）")


class ResetRequest(BaseModel):
    station_id: int | None = Field(default=None, ge=1, le=247)


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings.from_env()
    drill = Drill(settings)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        logging.getLogger("pymodbus").setLevel(logging.WARNING)
        await drill.start_sampler()
        yield
        await drill.stop_sampler()

    app = FastAPI(
        title="泵站 Modbus 换号演练网关",
        version="1.0.0",
        description="值班员选表和新站号发起换号；只有旧号不再应答且新号读到同一序列号才改走新号；"
                    "证据不足标为待核验，复查只读。",
        lifespan=lifespan,
    )
    app.state.drill = drill

    @app.exception_handler(DrillError)
    async def drill_error_handler(_req, exc: DrillError):
        return JSONResponse(status_code=exc.status_code, content={"detail": exc.detail})

    # ---------------- 表计与采样 ----------------
    @app.get("/")
    async def root():
        return {"service": "modbus-change-drill-gateway", "docs": "/docs",
                "meters": [m.cfg.id for m in drill.meters.values()]}

    @app.get("/meters")
    async def list_meters():
        return drill.list_meters()

    @app.get("/meters/{meter_id}")
    async def get_meter(meter_id: str):
        return drill.get_meter(meter_id).view()

    @app.post("/meters/{meter_id}/sample")
    async def sample_meter(meter_id: str):
        """手动采样：返回读数及耗时。其它表核验未结束不影响本接口。"""
        return await drill.sample_now(meter_id)

    # ---------------- 换号演练 ----------------
    @app.post("/changes", status_code=201)
    async def start_change(req: ChangeRequest):
        """发起换号：占用则退回（原表照常采样）；否则暂停本表采样、写站号、窗口内取证。"""
        ch = await drill.start_change(req.meter_id, req.new_station_id, req.verify_window_s)
        return ch.view()

    @app.get("/changes")
    async def list_changes():
        return [ch.view() for ch in drill.changes.values()]

    @app.get("/changes/{change_id}")
    async def get_change(change_id: str):
        return drill.get_change(change_id).view()

    @app.post("/changes/{change_id}/recheck")
    async def recheck(change_id: str):
        """只读复查：重复取证，不再写站号。"""
        return (await drill.recheck(change_id)).view()

    # ---------------- 样表故障注入代理（演示用） ----------------
    async def _proxy(meter_id: str, method: str, path: str, body: dict | None = None):
        m = drill.get_meter(meter_id)
        url = m.cfg.control_url + path
        async with httpx.AsyncClient(timeout=5) as client:
            try:
                resp = await client.request(method, url, json=body)
                resp.raise_for_status()
            except httpx.HTTPError as exc:
                raise DrillError(502, f"样表 {meter_id} 控制口不可达: {exc}") from exc
        return resp.json()

    @app.get("/simulators/{meter_id}/state")
    async def sim_state(meter_id: str):
        return await _proxy(meter_id, "GET", "/control/state")

    @app.post("/simulators/{meter_id}/faults")
    async def sim_faults(meter_id: str, update: FaultsUpdate):
        return await _proxy(meter_id, "POST", "/control/faults",
                            update.model_dump(exclude_none=True))

    @app.post("/simulators/{meter_id}/reset")
    async def sim_reset(meter_id: str, req: ResetRequest | None = None):
        return await _proxy(meter_id, "POST", "/control/reset",
                            req.model_dump() if req else None)

    return app


app = create_app()
