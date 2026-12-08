"""换号演练状态机与取证。

换号流程：预检（占用检查 + 读当前序列号）→ 暂停该表采样 → 写站号 → 核验窗口内反复取证：
  提交条件（两条同时具备才改走新号）：
    1. 旧站号不再应答
    2. 新站号读到与预检一致的序列号
  窗口耗尽仍证据不足 → 标为待核验（pending_verification），该表采样保持暂停。
  复查（recheck）只读：重复取证，绝不再写站号。

取证（evidence）：
  POST /evidence 选表 + 应答时限，按当前站号经 Modbus TCP 读一次序列号；
  与采样/换号共用同一把"每表互斥锁"，换号暂停期间拒绝取证。
  网关侧判定（连没连上、有没有按时收到应答）一经产生就不再改写；
  样表侧收发包记录另行查询，暂缺标"待确认"，可凭取证编号补查，补查绝不重发请求。
"""
from __future__ import annotations

import asyncio
import itertools
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone

import httpx

from . import bus
from .config import MeterConfig, Settings

COMMITTED = "committed"
PENDING = "pending_verification"
VERIFYING = "verifying"

SAMPLE_CONFIRMED = "confirmed"
SAMPLE_PENDING = "pending_confirmation"
SAMPLE_NOT_APPLICABLE = "not_applicable"

SETTLED_STATES = {"sent", "exception", "dropped", "silent", "send_failed"}
ATTEMPTED_STATES = {"sent", "exception", "send_failed"}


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


@dataclass
class EvidenceRecord:
    """一次取证：网关侧判定 + 样表侧收发记录（可补查）。"""
    id: str
    meter_id: str
    station_id: int
    response_deadline_ms: float
    transaction_id: int
    status: str = SAMPLE_PENDING          # confirming | confirmed
    gateway: dict = field(default_factory=dict)
    meter_trace: dict = field(default_factory=dict)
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
        self.evidences: dict[str, EvidenceRecord] = {}
        self._locks = {mid: asyncio.Lock() for mid in self.meters}
        self._seq = itertools.count(1)
        self._ev_seq = itertools.count(1)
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

    # ---------------- 取证 ----------------
    def get_evidence(self, evidence_id: str) -> EvidenceRecord:
        ev = self.evidences.get(evidence_id)
        if ev is None:
            raise DrillError(404, f"未知取证编号: {evidence_id}")
        return ev

    def _trace_window(self, ev: EvidenceRecord) -> tuple[int, int]:
        """锁定这一笔的时间窗：发送前 2s 到应答时限后 3s。

        时间窗与事务号、本地端口一起构成三重索引，避免巡检或另一笔试读
        （即便事务号相同、甚至来自同一源端口）被误认成本笔。
        """
        sent = ev.gateway.get("sent_at_ms") or ev.gateway.get("created_at_ms") or 0
        deadline = ev.gateway.get("response_deadline_ms") or ev.response_deadline_ms
        until = ev.gateway.get("response_at_ms") or sent
        return sent - 2000, int(until + deadline + 3000)

    def _match_trace(self, ev: EvidenceRecord, records: list[dict]) -> list[dict]:
        gw = ev.gateway
        sent = gw.get("sent_at_ms")
        rows = []
        for rec in records:
            if rec.get("transaction_id") != ev.transaction_id:
                continue
            if rec.get("function") != bus.FC_READ_HOLDING:
                continue
            if rec.get("unit_id") != ev.station_id:
                continue
            if rec.get("address") != bus.SERIAL_ADDR or rec.get("quantity") != bus.SERIAL_REGS:
                continue
            # 连接身份：网关本地端口 == 样表侧 peer_port
            if gw.get("local_port") is not None and rec.get("peer_port") != gw["local_port"]:
                continue
            if sent is not None and rec.get("received_at_ms") is not None:
                # 样表时钟与网关时钟同机；允许 2s 之内的时间偏差
                if abs(rec["received_at_ms"] - sent) > 2000:
                    continue
            rows.append(rec)
        return rows

    @staticmethod
    def _classify_trace(ev: EvidenceRecord, matched: list[dict], *,
                        lookup: bool) -> dict:
        """把匹配到的样表记录归纳成"样表收发"证据。

        判定规则：
        - 没有匹配记录：请求未到样表（或记录暂缺）→ 待确认
        - 有记录且已落定：以设备侧记录为准（sent/exception/dropped/silent/send_failed）
        - 有记录但仍 pending：本次在样表应答延迟窗口内 → 待确认，之后可补查
        - response_state=unreachable：连接未建立，样表记录不适用
        网关侧的 on_time 判定一旦落定就不再改写；补查只补充样表侧事实。
        """
        gw = ev.gateway
        base = {
            "state": SAMPLE_PENDING,
            "reason": None,
            "records": matched,
            "checked_at": _now_iso(),
            "lookup": lookup,
        }
        if gw.get("response_state") == "unreachable":
            base["state"] = SAMPLE_NOT_APPLICABLE
            base["reason"] = "网关未建立连接，样表无本笔记录"
            return base
        if not matched:
            base["reason"] = ("补查时样表仍无本笔记录" if lookup
                              else "样表收发记录暂缺（可能尚未落盘），可凭编号补查")
            return base
        states = {r.get("response_state") for r in matched}
        if states & ATTEMPTED_STATES:
            base["state"] = SAMPLE_CONFIRMED
            base["reason"] = "样表已就本笔请求发出应答"
            return base
        if states & {"dropped", "silent"}:
            base["state"] = SAMPLE_CONFIRMED
            base["reason"] = "样表收到请求但按故障注入未回应答"
            return base
        # 全部 pending：样表仍在延迟应答窗口内
        base["reason"] = "样表已收到请求，应答仍在延迟窗口内，可凭编号补查"
        return base

    async def _fetch_meter_trace(self, ev: EvidenceRecord) -> list[dict]:
        m = self.get_meter(ev.meter_id)
        since_ms, until_ms = self._trace_window(ev)
        query_timeout = self.settings.evidence_trace_query_s
        async with httpx.AsyncClient(timeout=query_timeout) as client:
            try:
                resp = await client.get(
                    m.cfg.control_url + "/control/trace",
                    params={"limit": 512, "transaction_id": ev.transaction_id,
                            "kind": "read_serial",
                            "since_ms": since_ms, "until_ms": until_ms})
                resp.raise_for_status()
            except httpx.HTTPError as exc:
                raise DrillError(502, f"样表 {ev.meter_id} 控制口不可达，"
                                      f"无法补查收发记录: {exc}") from exc
        return resp.json().get("records", [])

    async def _collect_trace(self, ev: EvidenceRecord, *, lookup: bool) -> dict:
        """查样表收发记录并按三重索引锁定本笔。查询失败只标待确认，不抛错。"""
        try:
            records = await self._fetch_meter_trace(ev)
        except DrillError as exc:
            ev.meter_trace = {
                "state": SAMPLE_PENDING,
                "reason": f"样表收发记录查询失败：{exc.detail}",
                "records": [],
                "checked_at": _now_iso(),
                "lookup": lookup,
            }
            ev.log("trace_lookup_failed", error=exc.detail, lookup=lookup)
            return ev.meter_trace
        matched = self._match_trace(ev, records)
        verdict = self._classify_trace(ev, matched, lookup=lookup)
        ev.meter_trace = verdict
        if verdict["state"] == SAMPLE_CONFIRMED:
            ev.status = "confirmed"
        elif verdict["state"] == SAMPLE_NOT_APPLICABLE and ev.status != "confirmed":
            ev.status = SAMPLE_NOT_APPLICABLE
        ev.log("trace_checked", state=verdict["state"],
               matched=len(matched), lookup=lookup)
        return ev.meter_trace

    async def start_evidence(self, meter_id: str, response_deadline_ms: float,
                             transaction_id: int | None = None,
                             trace_settle_ms: float | None = None) -> EvidenceRecord:
        """取证：选表 + 应答时限，按当前站号经 Modbus TCP 读一次序列号。

        沿用同表互斥锁与换号暂停规则（换号中的表拒绝取证，避免与换号抢总线）。
        """
        m = self.get_meter(meter_id)
        if m.active_change_id is not None or m.sampling != "active":
            raise DrillError(409, f"表 {meter_id} 正在换号演练，取证已暂停")
        deadline_ms = float(response_deadline_ms)
        settle_ms = 0.0
        if trace_settle_ms is None:
            settle_ms = min(deadline_ms * 1.5, 15000.0)
        else:
            settle_ms = min(float(trace_settle_ms), 15000.0)
        async with self._locks[meter_id]:
            ev = EvidenceRecord(
                id=f"EV-{next(self._ev_seq):04d}",
                meter_id=meter_id,
                station_id=m.station_id,
                response_deadline_ms=round(deadline_ms, 1),
                transaction_id=transaction_id or 0,
            )
            self.evidences[ev.id] = ev
            ev.log("created", note="取证开始", station_id=m.station_id,
                   response_deadline_ms=round(deadline_ms, 1),
                   trace_settle_ms=round(settle_ms, 1))
            deadline_s = deadline_ms / 1000.0
            probe = await bus.probe_serial(
                m.cfg.host, m.cfg.port, m.station_id,
                timeout=deadline_s, response_grace=settle_ms / 1000.0,
                transaction_id=transaction_id)
            ev.transaction_id = probe["transaction_id"]
            ev.gateway = {
                "connected": probe["connected"],
                "connect_error": probe["connect_error"],
                "local_port": probe["local_port"],
                "request_sent": probe["request_sent"],
                "response_state": probe["response_state"],
                "response_received": probe["response_received"],
                "on_time": probe["on_time"],
                "round_trip_ms": probe["round_trip_ms"],
                "error": probe["error"],
                "serial": probe["serial"],
                "sent_at_ms": probe["sent_at_ms"],
                "response_at_ms": probe["response_at_ms"],
                "response_deadline_ms": round(deadline_ms, 1),
                "late_response_window_ms": probe.get("late_response_window_ms"),
                "late_response_observed": probe.get("late_response_observed"),
            }
            ev.log("probe_done", response_state=probe["response_state"],
                   on_time=probe["on_time"], connected=probe["connected"])
            if probe["response_state"] == "unreachable":
                ev.meter_trace = self._classify_trace(ev, [], lookup=False)
                ev.status = SAMPLE_NOT_APPLICABLE
            else:
                await self._collect_trace(ev, lookup=False)
            return ev

    async def lookup_evidence(self, evidence_id: str) -> EvidenceRecord:
        """凭取证编号补查样表收发记录；绝不重发 Modbus 请求。

        网关侧判定（连接结果、是否按时收到应答、on_time）保持原样，
        只补充/刷新样表侧事实；样表迟回的包不会把超时改成成功。
        """
        ev = self.get_evidence(evidence_id)
        if ev.gateway.get("response_state") == "unreachable":
            ev.log("lookup_skipped", note="网关未建立连接，无本笔请求可查")
            ev.meter_trace = {
                "state": SAMPLE_NOT_APPLICABLE,
                "reason": "网关未建立连接，样表无本笔记录",
                "records": [],
                "checked_at": _now_iso(),
                "lookup": True,
            }
            return ev
        ev.log("lookup_started", note="补查样表收发记录（不重发请求）")
        await self._collect_trace(ev, lookup=True)
        ev.log("lookup_done", state=ev.meter_trace.get("state"))
        return ev

