"""网关配置：表计注册表 + 演练参数，均可经环境变量覆盖。"""
from __future__ import annotations

import json
import os
from dataclasses import dataclass


@dataclass(frozen=True)
class MeterConfig:
    id: str
    host: str
    port: int            # Modbus TCP 端口
    station_id: int      # 当前（已提交）站号
    control_url: str     # 样表故障注入控制口


@dataclass(frozen=True)
class Settings:
    meters: tuple[MeterConfig, ...]
    sample_interval_s: float = 5.0   # 后台采样周期
    verify_window_s: float = 5.0     # 默认核验窗口
    bus_timeout_s: float = 1.5       # 单次 Modbus 应答超时
    evidence_trace_query_s: float = 2.0  # 取证查样表收发记录的 HTTP 等待上限

    @classmethod
    def from_env(cls) -> "Settings":
        raw = os.environ.get("METERS_JSON")
        if raw:
            items = json.loads(raw)
        else:
            # 本地开发默认：两台样表跑在本机
            items = [
                {"id": "meter-a", "host": "127.0.0.1", "port": 11502,
                 "station_id": 1, "control_url": "http://127.0.0.1:19001"},
                {"id": "meter-b", "host": "127.0.0.1", "port": 11503,
                 "station_id": 2, "control_url": "http://127.0.0.1:19002"},
            ]
        return cls(
            meters=tuple(MeterConfig(**m) for m in items),
            sample_interval_s=float(os.environ.get("SAMPLE_INTERVAL_S", "5")),
            verify_window_s=float(os.environ.get("VERIFY_WINDOW_S", "5")),
            bus_timeout_s=float(os.environ.get("BUS_TIMEOUT_S", "1.5")),
            evidence_trace_query_s=float(
                os.environ.get("EVIDENCE_TRACE_QUERY_S", "2")),
        )
