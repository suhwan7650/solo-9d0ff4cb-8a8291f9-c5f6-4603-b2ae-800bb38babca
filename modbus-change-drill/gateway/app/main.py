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
    drop_read_responses: bool | None = Field(
        default=None, description="读请求已收到但不回应答（取证演练用）")
    read_response_delay_s: float | None = Field(
        default=None, ge=0, le=60,
        description="读应答延迟秒数（模拟应答迟到；超时应答会落入样表收发记录）")


class EvidenceRequest(BaseModel):
    meter_id: str = Field(description="选表")
    response_deadline_ms: float = Field(
        ge=50, le=15000, description="应答时限（毫秒）：超过即判为未按时收到应答")
    transaction_id: int | None = Field(
        default=None, ge=1, le=65535,
        description="指定 Modbus 事务号（可选；缺省随机。用于演示跨连接事务号相同）")
    trace_settle_ms: float | None = Field(
        default=None, ge=0, le=15000,
        description="应答超时后连接再保持的毫秒数，让迟到的应答落入样表记录；默认 1.5 倍时限")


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
        version="1.1.0",
        description="值班员选表和新站号发起换号；只有旧号不再应答且新号读到同一序列号才改走新号；"
                    "证据不足标为待核验，复查只读。另有读超时取证：选表+应答时限读一次序列号，"
                    "返回网关连接结果、是否按时收到应答和样表对这笔请求的收发记录。",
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

    # ---------------- 读超时取证 ----------------
    @app.post("/evidence", status_code=201)
    async def start_evidence(req: EvidenceRequest):
        """选表 + 应答时限，按当前站号读一次序列号；返回网关连接结果、
        是否按时收到应答，以及样表对这笔请求的收发记录。"""
        ev = await drill.start_evidence(
            req.meter_id, req.response_deadline_ms,
            req.transaction_id, req.trace_settle_ms)
        return ev.view()

    @app.get("/evidence")
    async def list_evidence():
        return [ev.view() for ev in drill.evidences.values()]

    @app.get("/evidence/{evidence_id}")
    async def get_evidence(evidence_id: str):
        return drill.get_evidence(evidence_id).view()

    @app.post("/evidence/{evidence_id}/lookup")
    async def lookup_evidence(evidence_id: str):
        """凭取证编号补查样表收发记录；不重发 Modbus 请求，不改网关原判定。"""
        return (await drill.lookup_evidence(evidence_id)).view()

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
