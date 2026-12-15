# REST API 与 RM2027 通信协议说明 (`API_AND_PROTOCOL.md`)

---

## 一、Web 控制台 REST API

默认绑定 `http://127.0.0.1:18885`（可通过 `--control-port` 修改）。所有响应均为 `application/json`。

### 1. 查询接口

| 方法与路径 | 说明 |
| :--- | :--- |
| `GET /` | 内置中文 Web 管理控制台 |
| `GET /api/state` | 获取完整快照：`mqtt` 统计、`auth` 策略、`clients` 在线客户端、`audit` 握手审计、`simulator` 比赛状态、`video` 推流状态 |
| `GET /api/diagnostics` | 执行完整环境检查，返回网卡 IP、端口监听、客户端配置比对、活跃终端检测、问题列表与推荐探测命令 |

`/api/state` 的 `simulator.video_link` 包含：键鼠/CustomControl 收包与丢弃计数、`custom_byte_block_tx`、50Hz 队列长度，以及 `targets`（每机器人 `cut` / `reason` / `peer_ip` 独立图传状态）。

### 2. 模式与倍速控制 (`POST /api/mode`)

可传任意部分字段进行热更新：

```json
{
  "mode": "auto",
  "random_events": "normal",
  "speed": 2.0,
  "auto_loop": true,
  "respect_video_rules": true,
  "video_stages": [0, 1, 2, 3, 4]
}
```

- `mode`: `"auto"`（常规自动比赛）| `"manual"`（纯手动控制）| `"paused"`（暂停）
- `random_events`: `"off"` | `"low"` | `"normal"` | `"high"`
- `speed`: `0.25` ~ `10.0`
- `respect_video_rules`: 设为 `true` 时，触发超热/黄牌/红牌将自动暂停发送 UDP HEVC 图传流。
- `video_stages`: 允许推流的阶段数组，默认 `[0,1,2,3,4]`（待机也推流，结算不推流）；传 `[0,1,2,3,4,5]` 恢复全阶段推流。

### 3. 手动事件与状态触发 (`POST /api/trigger`)

请求体格式：`{"action": "<动作名>", "params": { ... }}`

| `action` | `params` 示例 | 效果与触发协议 |
| :--- | :--- | :--- |
| `start_full_match` | `{}` | 切换到 `auto` 并从阶段 1（准备阶段）开始完整流程 |
| `start_battle` | `{"elapsed_s": 0}` | 直接进入阶段 4（7 分钟比赛） |
| `set_stage` | `{"stage": 3, "countdown_s": 5}` | 跳转至阶段 `0..5` |
| `jump_time` | `{"elapsed_s": 180}` | 跳转比赛已进行秒数（自动补发对应自然金币） |
| `reset` | `{"stage": 0, "elapsed_s": 0}` | 重置比赛状态（默认回到阶段 0 待机） |
| `dart_gate_open` | `{"firing_team": "blue"}` | 敌方飞镖开闸，向对方发送 `Event(10)`（37s 预警） |
| `dart_hit` | `{"firing_team": "blue", "target_id": 3}` | 飞镖命中，扣减前哨/基地血量并广播 `Event(9, "side,target")` 触发致盲 |
| `yellow_card` | `{"robot_id": 3, "seconds": 5}` | 下发 `PenaltyInfo(type=1)` 黄牌遮挡 |
| `second_yellow_card` | `{"robot_id": 3, "seconds": 10}` | 下发 `PenaltyInfo(type=2)` 二次黄牌遮挡 |
| `red_card` | `{"robot_id": 3}` | 下发 `PenaltyInfo(type=3)` 红牌永久锁定 |
| `overheat` | `{"robot_id": 3, "excess": 45}` | 设置热量超过上限并置超热锁，若 `respect_video_rules=true` 则断图传 |
| `clear_compliance` | `{}` | 清除超热/黄牌/红牌/致盲与图传模块故障并恢复图传 |
| `armor_hit` | `{"team": "red", "count": 10, "damage": 20}` | 注入 1~20 发 `RMH1` 格式 `CustomByteBlock` 装甲命中（按 50Hz 队列发送） |
| `flip_control` | `{"kind": "sentinel", "home": "blue"}` | 翻转控制区归属并触发 `Event(5..8)` |
| `mechanism_progress` | `{"mechanism_id": 4, "seconds": 5}` | 注入 `GlobalSpecialMechanism` 进度条 |
| `damage_outpost` | `{"team": "blue", "damage": 250}` | 扣减前哨血量，归零时触发 `Event(2)` |
| `outpost_stop` | `{"team": "blue"}` | 触发对方前哨停转 `Event(12)` |
| `set_base_hp` | `{"team": "red", "hp": 5000}` | 调整基地血量并触发 `Event(11)`（同步改变后勤系数 `λ`） |
| `base_armor_open` | `{"team": "blue"}` | 展开基地护甲并发送 `Event(13)` |
| `damage_robot` | `{"robot_id": 3, "damage": 50, "killer_id": 103}` | 对指定机器人扣血；归零时自动进入击杀/复活流程。`damage_type` 可选 `small/large/collision/dart/module/offline/penalty/server` |
| `kill_robot` | `{"victim_id": 103, "killer_id": 3}` | 击杀指定单位进入复活读条并发送 `Event(1)` |
| `common_command` | `{"robot_id": 3, "cmd_type": 1, "param": 10}` | 与 MQTT `CommonCommand` 共用同一校验；`cmd_type=1/2/3/4/5/6` 分别为本地兑换 17mm/42mm、确认复活、立即复活、远程兑换弹药、远程回血。结果写入该机器人的 `last_command_result` |
| `assembly_command` | `{"robot_id": 1, "operation": 0, "difficulty": 1}` | 与 MQTT `AssemblyCommand` 共用同一状态机；`operation=0/1/2` 为开始兑换/确认装配/取消装配 |
| `set_robot_zone` | `{"robot_id": 3, "zone": "supply", "inside": true}` | 模拟进入/离开区域。`zone=supply`（也接受 `exchange`）增删 `Buff type=6`；`zone=assembly` 设置重装装配区资格 |
| `respawn_finish` | `{"robot_id": 3}` | 测试快捷动作：跳过读条立即完成复活；选手端正常链路应使用 `common_command cmd_type=3` |
| `tech_core_step` | `{"team": "red", "level": 3}` | 测试快捷动作：直接完成重装科技核心升级，3 级起解锁 42mm 并触发 `Event(15)`；首枚 42mm 发射后触发 `Event(16)` |
| `tech_core_fail` | `{"team": "red", "reason_code": "2"}` | 触发装配失败 `Event(15)` |
| `install_42mm` | `{"team": "red"}` | 安装模块化 42mm 发射机构；首枚 42mm 发射后视为成功并触发 `Event(16)` |
| `rune_activate` | `{"team": "red", "arms": 8, "avg_rings": 9.1}` | 激活大小能量机关并触发 `Event(4)`/`Event(3)` |
| `module_fault` | `{"robot_id": 3, "module": "video_transmission", "state": 0}` | 设定 11 个模块之一的状态（`0` 离线 / `1` 在线 / `2` 违规） |
| `grant_buff` | `{"robot_id": 3, "buff_type": 2, "level": 25, "duration": 30}` | 授予机器人 Buff |
| `map_click` | `{"map_x": 14.0, "map_y": 7.5, "marker_type": 1}` | 广播地图标点 `MapClickInfo` |
| `custom_block` | `{"robot_id": 3, "text": "TEST-0311"}` | 设置指定机器人的 `CustomByteBlock` 周期数据（最大 300 字节，按 50Hz 发送）；不传 `robot_id` 时使用首个在线机器人 |
| `custom_block_clear` | `{"robot_id": 3}` | 清除指定机器人的自定义数据，恢复默认周期测试数据 |
| `raw_publish` | `{"topic": "Event", "payload_hex": "080a1200"}` | 向所有订阅客户端广播任意原始 Protobuf 字节流 |

#### 允许发弹量与远程兑换规则（协议 §5.4.2）

- 17mm 金币兑换上限 `1000 发/队`，非远程 `10 金币/10 发`；42mm 上限 `100 发/队`，非远程 `10 金币/1 发`。
- **非远程兑换（`cmd_type=1/2`）必须先处于可兑换区域**（己方补给区、已激活前哨站等）。模拟器用 `set_robot_zone zone=supply inside=true` 表示，并向该机器人下发持续有效的 `Buff type=6`；离开区域后清除，兑换被拒绝且不扣金币/不增加弹药。
- 远程兑换（`cmd_type=5`）与远程回血（`cmd_type=6`）仅限存活且处于脱战状态的地面机器人：17mm `150 金币/100 发`，42mm `150 金币/10 发`；回血价格随比赛时间递增，恢复当前上限血量的 60%。两者均在 **6 秒后生效**；期间战亡则失效且不退款。
- 复活：`cmd_type=3` 仅在 `respawn_progress >= respawn_required` 时成功；`cmd_type=4` 检查战亡状态与立即复活金币。手动模式下读条不会自动完成，需选手端发送 `cmd_type=3` 确认；自动模式到点自动复活。
- `RobotDynamicStatus.can_remote_ammo` / `can_remote_heal` 会同时检查脱战状态、剩余兑换额度与队伍金币；`/api/state` 另提供 `can_local_exchange`、`respawn_ready`、`respawn_required`、`in_supply_zone`、`in_assembly_zone` 与 `last_command_result`。
- 机器人 2/102 在 2027 协议附录二中为**保留位**；工程机器人特殊机制已取消（英雄与工程合并为重装机器人 1 号）。

#### 重装装配状态机（`AssemblyCommand` / `TechCoreMotionStateSync`）

- `tech_core_basic_state` 严格按协议：`1=初始位置`、`2=运动中`、`3=已到达对应位姿`；`tech_core_active=true` 才表示本次装配仍在进行。
- `operation=0`（开始兑换）要求：重装存活、位于装配区（`set_robot_zone zone=assembly`）、当前无进行中装配、难度为 `tech_level+1` 且已按比赛时间解锁。
- `operation=1`（确认装配）要求：本次装配仍在进行、难度与目标一致、重装仍在装配区，且 `basic_state=3`；`1/2` 状态提前确认会被拒绝。
- `operation=2`（取消装配）仅对进行中的装配有效，成功后 `basic_state` 回到 `1` 并产生 `Event(15)` 原因 `6`；装配完成后的 `basic_state=3` 不代表仍可取消。
- `/api/state` 的 `tech_core_active`、`tech_core_target_level`、`tech_core_max_difficulty`、`tech_core_remain_all_s/step_s`、`tech_core_putin/move/rotate` 可用于观察流程。

#### 重装机器人（ID 1 / 101）

- 开局 400 HP、50W 底盘；一级/二级装配提升至 450/500 HP；三级装配或安装 42mm 后提升至 600 HP、300 热量上限、100 热量冷却。
- 前 3 分钟且未成功发射 42mm 前拥有 **50% 防御增益**；三级/四级装配分别提供机器人/前哨站 **25%/50% 防御增益**，同类增益取最大值。
- 装配流程中重装无敌且发射机构断电；装配中战亡会判定装配失败（`Event(15)` 原因 4）。
- 42mm 发射机构首枚弹丸发射后发送 `Event(16)`；`damage_robot` 的 `large` 伤害会检查对方 42mm 装甲屏蔽（重装战亡/无弹/4 秒未开火时屏蔽）。

### 4. MQTT 登录认证与客户端管理 (`POST /api/auth`)

```json
{
  "auth_mode": "required",
  "username": "rm2027",
  "password": "secret",
  "strict_client_id": true,
  "fault_connack": 4,
  "fault_once": true,
  "kick_client_id": "3"
}
```

### 5. HEVC 模拟图传控制 (`POST /api/video`)

```json
{
  "enabled": true,
  "target_host": "127.0.0.1",
  "target_port": 3334,
  "auto_mirror_clients": true,
  "backend": "auto",
  "width": 1920,
  "height": 1080,
  "fps": 60,
  "bitrate_kbps": 8000,
  "video_dir": "videos",
  "video_file": "",
  "loop_mode": "all",
  "overlay_text": "",
  "loss_percent": 0.0
}
```

> 按 RM2027 通信协议 V1.0.0，图传码流固定为 **1920×1080@60 HEVC**；`width` / `height` / `fps` 不可通过 API 修改，传入其他值会返回 400。码率协议未规定，`bitrate_kbps` 可调。

也支持目录播放列表控制快捷指令：
- `{"action": "rescan"}`：立即重新扫描 `video_dir` 目录
- `{"action": "next"}` / `{"action": "prev"}`：切换到上/下一个视频文件
- `{"action": "play_file", "video_file": "match_01.mp4"}`：立即播放指定视频

### 6. 主动握手探测 (`POST /api/probe`)

```json
{
  "host": "127.0.0.1",
  "port": 3333,
  "client_id": "3",
  "username": "",
  "password": ""
}
```

---

## 二、RM2027 V1.0.0 MQTT 主题清单

### 下行主题（服务端 → 客户端，共 23 个）
`GameStatus`、`GlobalUnitStatus`、`GlobalLogisticsStatus`、`GlobalSpecialMechanism`、`Event`、`RobotInjuryStat`、`RobotRespawnStatus`、`RobotStaticStatus`、`RobotDynamicStatus`、`RobotModuleStatus`、`RobotPosition`、`Buff`、`PenaltyInfo`、`RobotPathPlanInfo`、`MapClickInfo`、`RadarInfoToClient`、`CustomByteBlock`、`TechCoreMotionStateSync`、`RobotPerformanceSelectionSync`、`RuneStatusSync`、`SentryStatusSync`、`DartSelectTargetStatusSync`、`SentryCtrlResult`。

### 上行主题（客户端 → 服务端，共 9 个）
`KeyboardMouseControl`、`CustomControl`、`MapClickCmd`、`AssemblyCommand`、`RobotPerformanceSelectionCommand`、`CommonCommand`、`RuneActivateCommand`、`DartCommand`、`SentryCtrlCommand`。

---

## 三、UDP `:3334` 图传包与 `RMH1` 格式

### 1. HEVC UDP 分片包结构
- 每包最大 `1400` 字节 = `8` 字节大端头 + 最大 `1392` 字节 Annex-B H.265 负载：
  - `bytes[0..2]`：`frame_number`（`uint16` 大端递增帧号）
  - `bytes[2..4]`：`fragment_index`（`uint16` 大端，当前帧分片序号，从 `0` 开始）
  - `bytes[4..8]`：`total_size`（`uint32` 大端，当前完整帧总字节数）

### 2. 自适应装甲 `CustomByteBlock` (`RMH1`) 结构
共 14 字节小端结构：
- `bytes[0..4]`：固定魔数 `b"RMH1"`
- `bytes[4]`：`armor_id`（低 4 位）
- `bytes[5]`：`reason`（低 4 位）
- `bytes[6..8]`：`hit_sequence`（`uint16` LE）
- `bytes[8..10]`：`x_mm`（`int16` LE）
- `bytes[10..12]`：`y_mm`（`int16` LE）
- `bytes[12..14]`：`damage`（`uint16` LE）
