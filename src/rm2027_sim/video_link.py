"""RM2027 图传链路控制面：键鼠输入、Custom* 数据与频率限制。"""

from __future__ import annotations

from dataclasses import dataclass
import struct
import time
from typing import Any, Mapping

from . import CUSTOM_BYTE_BLOCK_MAX_BYTES


class RateLimiter:
    """令牌桶限速器，允许少量突发以吸收网络抖动。"""

    __slots__ = ("rate", "capacity", "tokens", "last")

    def __init__(self, rate_hz: float, burst: float = 2.0) -> None:
        self.rate = float(rate_hz)
        self.capacity = max(1.0, float(burst))
        self.tokens = self.capacity
        self.last = time.monotonic()

    def allow(self) -> bool:
        now = time.monotonic()
        self.tokens = min(self.capacity, self.tokens + (now - self.last) * self.rate)
        self.last = now
        if self.tokens < 1.0:
            return False
        self.tokens -= 1.0
        return True


@dataclass
class ManualInput:
    """KeyboardMouseControl 的最新状态（最新值覆盖，不逐包积分）。"""

    mouse_x: int = 0
    mouse_y: int = 0
    mouse_z: int = 0
    left_button_down: bool = False
    right_button_down: bool = False
    mid_button_down: bool = False
    keyboard_value: int = 0
    updated_at: float = 0.0


class VideoLinkController:
    """汇总图传链路的输入、自定义数据与统计。"""

    MANUAL_TIMEOUT_S = 2.0

    def __init__(self) -> None:
        self._buckets: dict[tuple[int, str], RateLimiter] = {}
        self._inputs: dict[int, ManualInput] = {}
        self._custom_overrides: dict[int, bytes] = {}
        self._last_custom_control: dict[int, bytes] = {}
        self._payload_seq = 0
        self.stats: dict[str, int] = {
            "keyboard_mouse_rx": 0,
            "keyboard_mouse_rate_dropped": 0,
            "custom_control_rx": 0,
            "custom_control_oversize_dropped": 0,
            "custom_control_rate_dropped": 0,
            "custom_byte_block_tx": 0,
            "custom_byte_block_dropped": 0,
            "custom_byte_block_enqueued": 0,
        }

    def allow_uplink(self, session_id: int, topic: str, rate_hz: int) -> bool:
        key = (session_id, topic)
        bucket = self._buckets.get(key)
        if bucket is None:
            bucket = RateLimiter(rate_hz, burst=2.0)
            self._buckets[key] = bucket
        return bucket.allow()

    def update_keyboard_mouse(self, robot_id: int, cmd: Mapping[str, Any]) -> None:
        self.stats["keyboard_mouse_rx"] += 1
        self._inputs[robot_id] = ManualInput(
            mouse_x=int(cmd.get("mouse_x", 0) or 0),
            mouse_y=int(cmd.get("mouse_y", 0) or 0),
            mouse_z=int(cmd.get("mouse_z", 0) or 0),
            left_button_down=bool(cmd.get("left_button_down", False)),
            right_button_down=bool(cmd.get("right_button_down", False)),
            mid_button_down=bool(cmd.get("mid_button_down", False)),
            keyboard_value=int(cmd.get("keyboard_value", 0) or 0) & 0xFFFF,
            updated_at=time.monotonic(),
        )

    def update_custom_control(self, robot_id: int, data: bytes) -> None:
        self.stats["custom_control_rx"] += 1
        self._last_custom_control[robot_id] = data

    def manual_input(self, robot_id: int, now: float | None = None) -> ManualInput | None:
        inp = self._inputs.get(robot_id)
        if inp is None:
            return None
        current = time.monotonic() if now is None else now
        if current - inp.updated_at > self.MANUAL_TIMEOUT_S:
            return None
        return inp

    def active_inputs(self, now: float | None = None) -> dict[int, ManualInput]:
        current = time.monotonic() if now is None else now
        return {
            robot_id: inp
            for robot_id, inp in self._inputs.items()
            if current - inp.updated_at <= self.MANUAL_TIMEOUT_S
        }

    def active_robot_ids(self, now: float | None = None) -> set[int]:
        return set(self.active_inputs(now))

    def prune(self, active_robot_ids: set[int]) -> None:
        for robot_id in list(self._inputs):
            if robot_id not in active_robot_ids:
                self._inputs.pop(robot_id, None)

    def set_custom_override(self, robot_id: int, data: bytes) -> bool:
        if len(data) > CUSTOM_BYTE_BLOCK_MAX_BYTES:
            self.stats["custom_byte_block_dropped"] += 1
            return False
        self._custom_overrides[robot_id] = bytes(data)
        return True

    def clear_custom_override(self, robot_id: int) -> None:
        self._custom_overrides.pop(robot_id, None)

    def custom_payload(self, robot_id: int) -> bytes:
        override = self._custom_overrides.get(robot_id)
        if override is not None:
            return override
        self._payload_seq = (self._payload_seq + 1) & 0xFFFFFFFF
        now_ms = int(time.time() * 1000) & 0xFFFFFFFF
        header = struct.pack(">4sHII", b"RMS1", robot_id & 0xFFFF, self._payload_seq, now_ms)
        return header + bytes(32 - len(header))
