"""换号演练状态机。

流程：预检（占用检查 + 读当前序列号）→ 暂停该表采样 → 写站号 → 核验窗口内反复取证：
  提交条件（两条同时具备才改走新号）：
    1. 旧站号不再应答
    2. 新站号读到与预检一致的序列号
  窗口耗尽仍证据不足 → 标为待核验（pending_verification），该表采样保持暂停。
  复查（recheck）只读：重复取证，绝不再写站号。
"""
from __future__ import annotations

import asyncio
import itertools
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone

from . import bus
from .config import MeterConfig, Settings

COMMITTED = "committed"
PENDING = "pending_verification"
VERIFYING = "verifying"


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


class DrillError(Exception):
    def __init__(self, status_code: int, detail: str):
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


@dataclass
class MeterState:
    cfg: MeterConfig
    station_id: int
    serial: str | None = None
    sampling: str = "active"           # active | paused
    active_change_id: str | None = None
    last_reading: dict | None = None
    last_sample_at: str | None = None
    last_error: str | None = None

    def view(self) -> dict:
        return {
            "id": self.cfg.id,
            "host": self.cfg.host,
            "port": self.cfg.port,
            "station_id": self.station_id,
            "serial": self.serial,
            "sampling": self.sampling,
            "active_change_id": self.active_change_id,
            "last_reading": self.last_reading,
            "last_sample_at": self.last_sample_at,
            "last_error": self.last_error,
            "control_url": self.cfg.control_url,
        }


@dataclass
class ChangeRecord:
    id: str
    meter_id: str
    old_station_id: int
    new_station_id: int
    serial_expected: str
    status: str = VERIFYING
    write_response: str | None = None  # ok | timeout | error: ...
    evidence: dict = field(default_factory=lambda: {
        "old_id_silent": None,
        "old_id_serial": None,
        "new_id_serial": None,
        "verify_attempts": 0,
        "rechecks": 0,
    })
    timeline: list = field(default_factory=list)
    created_at: str = field(default_factory=_now_iso)
    updated_at: str = field(default_factory=_now_iso)

    def log(self, event: str, **detail):
        self.timeline.append({"t": _now_iso(), "event": event, **detail})
        self.updated_at = _now_iso()

    def view(self) -> dict:
        return asdict(self)


class Drill:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.meters: dict[str, MeterState] = {
            m.id: MeterState(cfg=m, station_id=m.station_id) for m in settings.meters
        }
        self.changes: dict[str, ChangeRecord] = {}
        self._locks = {mid: asyncio.Lock() for mid in self.meters}
        self._seq = itertools.count(1)
        self._sampler_task: asyncio.Task | None = None

    # ---------------- 基础 ----------------
    def get_meter(self, meter_id: str) -> MeterState:
        m = self.meters.get(meter_id)
        if m is None:
            raise DrillError(404, f"未知表计: {meter_id}")
        return m

    def list_meters(self) -> list[dict]:
        return [m.view() for m in self.meters.values()]

    def get_change(self, change_id: str) -> ChangeRecord:
        ch = self.changes.get(change_id)
        if ch is None:
            raise DrillError(404, f"未知换号单: {change_id}")
        return ch

    # ---------------- 采样 ----------------
    async def sample_now(self, meter_id: str) -> dict:
        """值班员手动采样。不受其它表换号影响；本表在演练中则拒绝。"""
        m = self.get_meter(meter_id)
        if m.active_change_id is not None or m.sampling != "active":
            raise DrillError(409, f"表 {meter_id} 正在换号演练，采样已暂停")
        async with self._locks[meter_id]:
            return await self._do_sample(m)

    async def _do_sample(self, m: MeterState) -> dict:
        t0 = time.monotonic()
        cfg, timeout = m.cfg, self.settings.bus_timeout_s
        serial = await bus.read_serial(cfg.host, cfg.port, m.station_id, timeout)
        reading = await bus.read_reading(cfg.host, cfg.port, m.station_id, timeout)
        elapsed_ms = (time.monotonic() - t0) * 1000
        m.serial = serial
        m.last_reading = reading
        m.last_sample_at = _now_iso()
        m.last_error = None
        return {
            "meter_id": cfg.id,
            "station_id": m.station_id,
            "serial": serial,
            "reading": reading,
            "elapsed_ms": round(elapsed_ms, 1),
            "sampled_at": m.last_sample_at,
        }

    async def _sampler_loop(self):
        while True:
            await asyncio.sleep(self.settings.sample_interval_s)
            for m in self.meters.values():
                if m.sampling != "active" or m.active_change_id is not None:
                    continue  # 演练中的表暂停采样
                if self._locks[m.cfg.id].locked():
                    continue
                try:
                    async with self._locks[m.cfg.id]:
                        await self._do_sample(m)
                except Exception as exc:  # 采样失败不中断巡检
                    m.last_error = str(exc)

    async def start_sampler(self):
        if self._sampler_task is None:
            self._sampler_task = asyncio.create_task(self._sampler_loop())

    async def stop_sampler(self):
        if self._sampler_task is not None:
            self._sampler_task.cancel()
            try:
                await self._sampler_task
            except asyncio.CancelledError:
                pass
            self._sampler_task = None

    # ---------------- 换号 ----------------
    async def start_change(self, meter_id: str, new_station: int,
                           verify_window_s: float | None = None) -> ChangeRecord:
        m = self.get_meter(meter_id)
        async with self._locks[meter_id]:
            if m.active_change_id is not None:
                raise DrillError(409, f"表 {meter_id} 已有进行中的换号单 {m.active_change_id}")
            if new_station == m.station_id:
                raise DrillError(409, f"新站号 {new_station} 与当前站号相同")
            self._check_not_occupied_sync(meter_id, new_station)
            await self._check_not_occupied_on_bus(m, new_station)

            cfg, timeout = m.cfg, self.settings.bus_timeout_s
            try:
                serial_expected = await bus.read_serial(cfg.host, cfg.port, m.station_id, timeout)
            except bus.BusError as exc:
                raise DrillError(502, f"预检失败：站号 {m.station_id} 读不到序列号（{exc}），未做任何改动") from exc

            ch = ChangeRecord(
                id=f"CHG-{next(self._seq):04d}",
                meter_id=meter_id,
                old_station_id=m.station_id,
                new_station_id=new_station,
                serial_expected=serial_expected,
            )
            self.changes[ch.id] = ch
            m.active_change_id = ch.id
            m.sampling = "paused"  # 发出改号后暂停这台表的采样
            ch.log("created", note="预检通过，暂停本表采样", serial_expected=serial_expected)

            ch.log("write_sent", register=bus.STATION_ADDR, value=new_station)
            try:
                await bus.write_station_id(cfg.host, cfg.port, m.station_id, new_station, timeout)
                ch.write_response = "ok"
            except bus.BusTimeout:
                # 写应答丢失：写可能已生效，只能靠核验取证
                ch.write_response = "timeout"
            except bus.BusError as exc:
                ch.write_response = f"error: {exc}"
            ch.log("write_response", result=ch.write_response)

            window = verify_window_s or self.settings.verify_window_s
            deadline = time.monotonic() + window
            while True:
                ch.evidence["verify_attempts"] += 1
                if await self._verify_once(m, ch):
                    self._commit(m, ch)
                    break
                if time.monotonic() >= deadline:
                    ch.status = PENDING
                    ch.log("pending_verification", note="证据不足，标为待核验；复查只读，不再写站号")
                    break
                await asyncio.sleep(0.3)
            return ch

    def _check_not_occupied_sync(self, meter_id: str, new_station: int):
        """全厂站号唯一策略：注册表内任何其它表占用即退回。"""
        for other in self.meters.values():
            if other.cfg.id != meter_id and other.station_id == new_station:
                raise DrillError(409, f"站号 {new_station} 已被 {other.cfg.id} 占用，退回")

    async def _check_not_occupied_on_bus(self, m: MeterState, new_station: int):
        """总线探测：目标端点上该站号若有设备应答，同样退回。"""
        cfg = m.cfg
        try:
            serial = await bus.read_serial(cfg.host, cfg.port, new_station,
                                           self.settings.bus_timeout_s)
        except (bus.BusTimeout, bus.BusUnreachable):
            return  # 静默 = 空闲
        raise DrillError(409, f"站号 {new_station} 在 {cfg.host}:{cfg.port} 已有设备应答 "
                              f"(serial={serial})，退回")

    async def _verify_once(self, m: MeterState, ch: ChangeRecord) -> bool:
        """一轮只读取证：旧号是否静默、新号序列号是否一致。"""
        cfg, timeout = m.cfg, self.settings.bus_timeout_s
        ev = ch.evidence
        try:
            ev["old_id_serial"] = await bus.read_serial(cfg.host, cfg.port,
                                                        ch.old_station_id, timeout)
            ev["old_id_silent"] = False
        except (bus.BusTimeout, bus.BusUnreachable):
            ev["old_id_silent"] = True
            ev["old_id_serial"] = None
        try:
            ev["new_id_serial"] = await bus.read_serial(cfg.host, cfg.port,
                                                        ch.new_station_id, timeout)
        except (bus.BusTimeout, bus.BusUnreachable):
            ev["new_id_serial"] = None
        ok = ev["old_id_silent"] is True and ev["new_id_serial"] == ch.serial_expected
        ch.log("verify", old_id_silent=ev["old_id_silent"],
               new_id_serial=ev["new_id_serial"], ok=ok)
        return ok

    def _commit(self, m: MeterState, ch: ChangeRecord):
        m.station_id = ch.new_station_id
        m.serial = ch.serial_expected
        m.sampling = "active"
        m.active_change_id = None
        ch.status = COMMITTED
        ch.log("committed", note="旧号不应答且新号序列号一致，改走新号，恢复采样")

    async def recheck(self, change_id: str) -> ChangeRecord:
        """只读复查：重复取证，绝不再写站号。"""
        ch = self.get_change(change_id)
        if ch.status == COMMITTED:
            raise DrillError(409, f"换号单 {change_id} 已提交，无需复查")
        m = self.meters[ch.meter_id]
        async with self._locks[ch.meter_id]:
            ch.evidence["rechecks"] += 1
            ch.log("recheck", note="只读复查")
            if await self._verify_once(m, ch):
                self._commit(m, ch)
            else:
                ch.status = PENDING
                ch.log("still_pending", note="证据仍不足")
            return ch
