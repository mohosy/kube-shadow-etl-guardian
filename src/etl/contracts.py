from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

PHASES = {"PREP", "DOCK", "CUT", "SUTURE", "CLOSE"}


@dataclass(frozen=True)
class SurgicalEventRecord:
    event_id: str
    session_id: str
    ts_utc: str
    robot_id: str
    phase: str
    torque_nm: float
    motion_jitter_mm: float
    packet_loss_pct: float
    anomaly_flag: bool
    firmware_version: str

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> SurgicalEventRecord:
        required = {
            "event_id",
            "session_id",
            "ts_utc",
            "robot_id",
            "phase",
            "torque_nm",
            "motion_jitter_mm",
            "packet_loss_pct",
            "anomaly_flag",
            "firmware_version",
        }
        missing = required - payload.keys()
        if missing:
            raise ValueError(f"Missing required fields: {sorted(missing)}")

        UUID(str(payload["event_id"]))
        datetime.fromisoformat(str(payload["ts_utc"]).replace("Z", "+00:00"))

        phase = str(payload["phase"])
        if phase not in PHASES:
            raise ValueError(f"Unsupported phase: {phase}")

        packet_loss_pct = float(payload["packet_loss_pct"])
        if packet_loss_pct < 0:
            raise ValueError("packet_loss_pct cannot be negative")

        return cls(
            event_id=str(payload["event_id"]),
            session_id=str(payload["session_id"]),
            ts_utc=str(payload["ts_utc"]),
            robot_id=str(payload["robot_id"]),
            phase=phase,
            torque_nm=float(payload["torque_nm"]),
            motion_jitter_mm=float(payload["motion_jitter_mm"]),
            packet_loss_pct=packet_loss_pct,
            anomaly_flag=bool(payload["anomaly_flag"]),
            firmware_version=str(payload["firmware_version"]),
        )

    def as_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "session_id": self.session_id,
            "ts_utc": self.ts_utc,
            "robot_id": self.robot_id,
            "phase": self.phase,
            "torque_nm": self.torque_nm,
            "motion_jitter_mm": self.motion_jitter_mm,
            "packet_loss_pct": self.packet_loss_pct,
            "anomaly_flag": self.anomaly_flag,
            "firmware_version": self.firmware_version,
        }


@dataclass(frozen=True)
class DriftCheckResult:
    run_id: str
    check_id: str
    status: str
    observed_value: float
    threshold: float
    checked_at_utc: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "check_id": self.check_id,
            "status": self.status,
            "observed_value": self.observed_value,
            "threshold": self.threshold,
            "checked_at_utc": self.checked_at_utc,
        }
