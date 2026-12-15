"""RM2027 simulation server package (MQTT 3.1.1 broker, match engine, HEVC UDP stream, diagnostics & web UI)."""

from __future__ import annotations

__version__ = "2027.1.0"

# 官方 RM2027 通信协议 V1.0.0 图传链路硬指标
OFFICIAL_VIDEO_WIDTH = 1920
OFFICIAL_VIDEO_HEIGHT = 1080
OFFICIAL_VIDEO_FPS = 60
OFFICIAL_VIDEO_CODEC = "HEVC/H.265"

# §1.4 / §2.2：0x0311 CustomControl 最大 60 字节，0x0310 CustomByteBlock 最大 2.4 kbit (300 字节)
CUSTOM_CONTROL_MAX_BYTES = 60
CUSTOM_BYTE_BLOCK_MAX_BYTES = 300

# §2.1 频率上限：KeyboardMouseControl / CustomControl ≤75Hz，CustomByteBlock ≤50Hz
KEYBOARD_MOUSE_MAX_HZ = 75
CUSTOM_CONTROL_MAX_HZ = 75
CUSTOM_BYTE_BLOCK_MAX_HZ = 50

INBOUND_TOPICS: tuple[str, ...] = (
    "GameStatus",
    "GlobalUnitStatus",
    "GlobalLogisticsStatus",
    "GlobalSpecialMechanism",
    "Event",
    "RobotInjuryStat",
    "RobotRespawnStatus",
    "RobotStaticStatus",
    "RobotDynamicStatus",
    "RobotModuleStatus",
    "RobotPosition",
    "Buff",
    "PenaltyInfo",
    "RobotPathPlanInfo",
    "MapClickInfo",
    "RadarInfoToClient",
    "CustomByteBlock",
    "TechCoreMotionStateSync",
    "RobotPerformanceSelectionSync",
    "RuneStatusSync",
    "SentryStatusSync",
    "DartSelectTargetStatusSync",
    "SentryCtrlResult",
)

OUTBOUND_TOPICS: tuple[str, ...] = (
    "KeyboardMouseControl",
    "CustomControl",
    "MapClickCmd",
    "AssemblyCommand",
    "RobotPerformanceSelectionCommand",
    "CommonCommand",
    "RuneActivateCommand",
    "DartCommand",
    "SentryCtrlCommand",
)

VALID_ROBOT_IDS: frozenset[int] = frozenset(
    {1, 3, 4, 5, 6, 7, 8, 9, 101, 103, 104, 105, 106, 107, 108, 109}
)


def team_for_robot_id(robot_id: int) -> str:
    return "blue" if robot_id >= 100 else "red"


def robot_type_for_id(robot_id: int) -> int:
    suffix = robot_id % 100
    if suffix in (1, 2):
        return 1  # Hero / Heavy
    if suffix in (3, 4, 5):
        return 3  # Infantry
    if suffix == 6:
        return 4  # Aerial
    if suffix == 7:
        return 5  # Sentry
    if suffix == 8:
        return 6  # Dart
    if suffix == 9:
        return 7  # Radar
    return 3
