"""Unit and integration tests for standalone rm2027-sim-server."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.request

ROOT_DIR = Path(__file__).resolve().parents[1]
SRC_DIR = ROOT_DIR / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from rm2027_sim import INBOUND_TOPICS, OUTBOUND_TOPICS, __version__
from rm2027_sim.cli import build_parser, load_config_file, main as cli_main, merge_settings
from rm2027_sim.diagnostics import (
    build_full_diagnostics,
    build_mqtt_connect_packet,
    build_mqtt_subscribe_packet,
    run_mqtt_probe,
)
from rm2027_sim.match_engine import MatchSimulator, respawn_progress_required
from rm2027_sim.mqtt_broker import AuthConfig, MqttBrokerServer, encode_remaining_length
from rm2027_sim.proto import (
    bool_field,
    build_rmh1_hit_bytes,
    bytes_field,
    decode_assembly_command,
    decode_common_command,
    decode_custom_control,
    decode_dart_command,
    decode_fields,
    decode_keyboard_mouse_control,
    decode_map_click_cmd,
    decode_performance_selection_command,
    decode_rune_activate_command,
    decode_sentry_ctrl_command,
    encode_buff,
    encode_custom_byte_block,
    encode_dart_select_target_status_sync,
    encode_event,
    encode_game_status,
    encode_global_logistics_status,
    encode_global_special_mechanism,
    encode_global_unit_status,
    encode_map_click_info,
    encode_penalty_info,
    encode_radar_info_to_client,
    encode_robot_dynamic_status,
    encode_robot_injury_stat,
    encode_robot_module_status,
    encode_robot_path_plan_info,
    encode_robot_performance_selection_sync,
    encode_robot_position,
    encode_robot_respawn_status,
    encode_robot_static_status,
    encode_rune_status_sync,
    encode_sentry_ctrl_result,
    encode_sentry_status_sync,
    encode_tech_core_motion_state_sync,
    float_field,
    to_signed_i32,
    uint_field,
)
from rm2027_sim.video_streamer import (
    SYNTHETIC_IDR,
    SYNTHETIC_TRAIL,
    SYNTHETIC_VPS_SPS_PPS,
    HevcVideoStreamer,
    VideoStreamerConfig,
    detect_available_backends,
    inspect_hevc_frame,
    iter_annexb_access_units,
    packetize_hevc_frame,
)
from rm2027_sim.web_ui import SimControlContext, SimWebServer


def _mqtt_publish_pkt(topic: str, payload: bytes, pkt_id: int = 1) -> bytes:
    tb = topic.encode("utf-8")
    body = len(tb).to_bytes(2, "big") + tb + pkt_id.to_bytes(2, "big") + payload
    return b"\x32" + encode_remaining_length(len(body)) + body


def _recv_exact(sock: socket.socket, n: int) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        c = sock.recv(n - len(buf))
        if not c:
            raise ConnectionError("eof")
        buf.extend(c)
    return bytes(buf)


def _recv_pkt(sock: socket.socket) -> tuple[int, bytes]:
    fb = _recv_exact(sock, 1)[0]
    mult = 1
    rem = 0
    while True:
        d = _recv_exact(sock, 1)[0]
        rem += (d & 0x7F) * mult
        if not (d & 0x80):
            break
        mult *= 128
    return fb, (_recv_exact(sock, rem) if rem else b"")


def _parse_publish_payload(body: bytes) -> tuple[str, bytes]:
    tsize = int.from_bytes(body[:2], "big")
    topic = body[2 : 2 + tsize].decode("utf-8")
    idx = 2 + tsize + 2
    return topic, body[idx:]


class _FakeSession:
    def __init__(
        self,
        session_id: int = 1,
        robot_id: int = 3,
        *,
        peer_ip: str = "127.0.0.1",
    ) -> None:
        self.session_id = session_id
        self.client_id = str(robot_id)
        self.robot_id = robot_id
        self.team = "red" if robot_id < 100 else "blue"
        self.peer_ip = peer_ip
        self.peer = f"{peer_ip}:50000"
        self.closed = False
        self.published: list[tuple[str, bytes]] = []

    async def publish(self, topic: str, payload: bytes, qos: int = 1) -> None:
        del qos
        self.published.append((topic, payload))


class _FakeBroker:
    def __init__(self, sessions: list[_FakeSession]) -> None:
        self._sessions = sessions

    def active_sessions(self) -> list[_FakeSession]:
        return self._sessions

    async def broadcast(self, topic: str, payload: object) -> int:
        del topic, payload
        return 0


class ProtobufTests(unittest.TestCase):
    def test_topic_counts(self) -> None:
        self.assertEqual(len(INBOUND_TOPICS), 23)
        self.assertEqual(len(OUTBOUND_TOPICS), 9)
        self.assertTrue(set(INBOUND_TOPICS).isdisjoint(OUTBOUND_TOPICS))

    def test_all_23_inbound_encoders_and_path_negatives(self) -> None:
        rmh1 = build_rmh1_hit_bytes(armor_id=2, reason=1, hit_sequence=7, x_mm=-45, y_mm=32, damage=20)
        self.assertTrue(rmh1.startswith(b"RMH1"))
        self.assertEqual(len(rmh1), 14)

        path = encode_robot_path_plan_info(
            intention=1,
            start_pos_x=138,
            start_pos_y=54,
            offset_x=[-15, 10],
            offset_y=[8, -12],
            sender_id=7,
        )
        f = decode_fields(path)
        self.assertEqual(f[1][0][1], 1)
        self.assertEqual(f[6][0][1], 7)
        packed_x = f[4][0][1]
        self.assertIsInstance(packed_x, bytes)
        self.assertGreater(len(packed_x), 2)

        samples = [
            encode_game_status(current_stage=4, stage_countdown_sec=300, stage_elapsed_sec=120),
            encode_global_unit_status(
                base_health=9000,
                base_status=1,
                base_shield=1,
                outpost_r_health=1000,
                outpost_r_status=1,
                enemy_base_health=8000,
                enemy_base_status=2,
                enemy_base_shield=1,
                outpost_b_health=700,
                outpost_b_status=4,
                robot_health=[400, 200, 200, 500, 350, 180, 190, 480],
                robot_bullets=[10, 150, 140, 300],
                total_damage_ally=1200,
                total_damage_enemy=900,
                total_cp_ally=60,
                total_cp_enemy=40,
            ),
            encode_global_logistics_status(
                remaining_economy=950, total_economy_obtained=1500, tech_level=2, encryption_level=1
            ),
            encode_global_special_mechanism([(4, 3), (2, 5)]),
            encode_event(9, "2,3"),
            encode_robot_injury_stat(total_damage=120, small_projectile_damage=100, killer_id=103),
            encode_robot_respawn_status(
                is_pending_respawn=True,
                total_respawn_progress=20,
                current_respawn_progress=10,
                can_free_respawn=False,
                gold_cost_for_respawn=160,
                can_pay_for_respawn=True,
            ),
            encode_robot_static_status(robot_id=3),
            encode_robot_dynamic_status(current_health=210, current_heat=42.5),
            encode_robot_module_status({"power_manager": 1, "video_transmission": 1}),
            encode_robot_position(x=10.5, y=7.2, z=0.1, yaw=90.0, robot_id=3),
            encode_buff(robot_id=3, buff_type=2, buff_level=-5, buff_max_time=30, buff_left_time=12),
            encode_penalty_info(penalty_type=1, penalty_effect_sec=5, total_penalty_num=1),
            path,
            encode_map_click_info(map_x=12.5, map_y=6.0),
            encode_radar_info_to_client([(1800, 720, 1)]),
            encode_custom_byte_block(rmh1),
            encode_tech_core_motion_state_sync(maximum_difficulty_level=3, basic_state=1),
            encode_robot_performance_selection_sync(shooter=1, chassis=2, sentry_control=1),
            encode_rune_status_sync(rune_status=3, activated_arms=8, average_rings=9.1),
            encode_sentry_status_sync(posture_id=1, is_weakened=False, is_powered=True),
            encode_dart_select_target_status_sync(target_id=3, open_state=2),
            encode_sentry_ctrl_result(command_id=10, result_code=0),
        ]
        self.assertEqual(len(samples), 23)
        for s in samples:
            self.assertGreater(len(s), 0)

    def test_all_9_outbound_decoders(self) -> None:
        km = decode_keyboard_mouse_control(uint_field(6, 0x15) + bool_field(4, True))
        self.assertEqual(km["keyboard_value"], 0x15)
        self.assertTrue(km["left_button_down"])

        cc = decode_custom_control(bytes_field(1, b"hello"))
        self.assertEqual(cc["data"], b"hello")

        mc = decode_map_click_cmd(
            uint_field(1, 2) + uint_field(3, 4) + uint_field(5, 67) + float_field(7, 14.5) + float_field(8, 6.2)
        )
        self.assertEqual(mc["ascii"], 67)
        self.assertAlmostEqual(float(mc["map_x"]), 14.5, places=3)

        ac = decode_assembly_command(uint_field(1, 1) + uint_field(2, 3))
        self.assertEqual((ac["operation"], ac["difficulty"]), (1, 3))

        pc = decode_performance_selection_command(uint_field(1, 2) + uint_field(2, 1) + uint_field(3, 1))
        self.assertEqual(pc["sentry_control"], 1)

        cm = decode_common_command(uint_field(1, 1) + uint_field(2, 250))
        self.assertEqual((cm["cmd_type"], cm["param"]), (1, 250))

        rc = decode_rune_activate_command(uint_field(1, 1))
        self.assertEqual(rc["activate"], 1)

        dc = decode_dart_command(uint_field(1, 5) + bool_field(2, True) + bool_field(3, True))
        self.assertEqual(dc["target_id"], 5)
        self.assertTrue(dc["launch_confirm"])

        sc = decode_sentry_ctrl_command(uint_field(1, 11))
        self.assertEqual(sc["command_id"], 11)
        self.assertEqual(to_signed_i32(0xFFFFFFFE), -2)


class BrokerMatchAndWebIntegrationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.loop = asyncio.new_event_loop()
        self.sim = MatchSimulator(mode="auto", random_events="normal", speed=1.0, start_stage=4, seed=42)

        async def on_sub(sess, topics):
            del topics
            await self.sim.push_full_snapshot_to_client(sess)

        self.auth = AuthConfig(auth_mode="required", users={"rm2027": "secret123"}, strict_client_id=True)
        self.broker = MqttBrokerServer(
            host="127.0.0.1",
            port=0,
            auth=self.auth,
            on_subscribe=on_sub,
            on_publish=self.sim.handle_client_command,
        )
        self.sim.attach_broker(self.broker)

        self.video = HevcVideoStreamer(
            VideoStreamerConfig(enabled=False, backend="synthetic"),
            is_cut_callback=self.sim.should_cut_video,
        )

        async def boot() -> None:
            await self.broker.start()
            self._sim_task = asyncio.create_task(self.sim.run_loop())

        self._thread = threading.Thread(target=self._run_loop, daemon=True)
        self._ready = threading.Event()
        self._thread.start()
        self._ready.wait(timeout=3.0)
        asyncio.run_coroutine_threadsafe(boot(), self.loop).result(timeout=3.0)

        ctx = SimControlContext(
            loop=self.loop,
            broker=self.broker,
            simulator=self.sim,
            video=self.video,
            listen_host="127.0.0.1",
            control_port=0,
        )
        self.web = SimWebServer("127.0.0.1", 0, ctx)
        self.web.start()

    def _run_loop(self) -> None:
        asyncio.set_event_loop(self.loop)
        self._ready.set()
        self.loop.run_forever()

    def tearDown(self) -> None:
        self.web.stop()
        self.video.stop()

        async def shutdown() -> None:
            self.sim.stop_loop()
            if hasattr(self, "_sim_task"):
                self._sim_task.cancel()
                await asyncio.gather(self._sim_task, return_exceptions=True)
            await self.broker.stop()

        asyncio.run_coroutine_threadsafe(shutdown(), self.loop).result(timeout=3.0)
        self.loop.call_soon_threadsafe(self.loop.stop)
        self._thread.join(timeout=3.0)
        self.loop.close()

    def _http(self, path: str, body: dict | None = None) -> tuple[int, dict]:
        url = f"http://127.0.0.1:{self.web.actual_port}{path}"
        if body is None:
            req = urllib.request.Request(url, method="GET")
        else:
            req = urllib.request.Request(
                url,
                data=json.dumps(body).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
        try:
            with urllib.request.urlopen(req, timeout=3.0) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as err:
            return err.code, json.loads(err.read().decode("utf-8"))

    def test_mqtt_auth_failures_diagnostics_and_perspective_isolation(self) -> None:
        port = self.broker.actual_port

        res_bad = run_mqtt_probe("127.0.0.1", port, client_id="3", username="rm2027", password="wrong")
        self.assertFalse(res_bad["ok"])
        self.assertIn("0x04", res_bad["steps"][-1]["detail"])

        res_id = run_mqtt_probe("127.0.0.1", port, client_id="999", username="rm2027", password="secret123")
        self.assertFalse(res_id["ok"])
        self.assertIn("0x02", res_id["steps"][-1]["detail"])

        with socket.create_connection(("127.0.0.1", port), timeout=2.0) as sock_v:
            sock_v.sendall(b"\x10\x0d\x00\x04MQTT\x03\x02\x00\x0a\x00\x013")
            fb, body = _recv_pkt(sock_v)
            self.assertEqual(fb >> 4, 2)
            self.assertEqual(body[1], 1)

        with socket.create_connection(("127.0.0.1", port), timeout=2.0) as sock_h:
            sock_h.sendall(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
            resp_banner = sock_h.recv(256)
            self.assertIn(b"HTTP/1.1 400", resp_banner)

        res_ok = run_mqtt_probe("127.0.0.1", port, client_id="3", username="rm2027", password="secret123")
        self.assertTrue(res_ok["ok"])

        _, auth_res = self._http("/api/auth", {"fault_connack": 5, "fault_once": True})
        self.assertEqual(auth_res["auth"]["fault_connack"], 5)
        res_fault = run_mqtt_probe("127.0.0.1", port, client_id="3", username="rm2027", password="secret123")
        self.assertFalse(res_fault["ok"])
        self.assertIn("0x05", res_fault["steps"][-1]["detail"])
        res_ok2 = run_mqtt_probe("127.0.0.1", port, client_id="3", username="rm2027", password="secret123")
        self.assertTrue(res_ok2["ok"])

        _, diag = self._http("/api/diagnostics")
        reasons = " ".join(r["reason"] for r in diag["recent_rejections"])
        self.assertIn("HTTP", reasons)
        self.assertIn("密码不匹配", reasons)

    def test_concurrent_red_blue_perspective_and_commands(self) -> None:
        port = self.broker.actual_port

        def connect_client(cid: str) -> socket.socket:
            s = socket.create_connection(("127.0.0.1", port), timeout=3.0)
            s.sendall(build_mqtt_connect_packet(client_id=cid, username="rm2027", password="secret123"))
            fb, body = _recv_pkt(s)
            self.assertEqual((fb >> 4, body), (2, b"\x00\x00"))
            for i, topic in enumerate(INBOUND_TOPICS, start=1):
                s.sendall(build_mqtt_subscribe_packet(i, topic, qos=1))
                _recv_pkt(s)
            return s

        red_sock = connect_client("3")
        blue_sock = connect_client("103")
        try:
            self._http("/api/trigger", {"action": "set_base_hp", "params": {"team": "red", "hp": 6200}})
            self._http("/api/trigger", {"action": "set_base_hp", "params": {"team": "blue", "hp": 8400}})

            def read_latest_global_unit(
                sock: socket.socket, exp_ally: int, exp_enemy: int
            ) -> dict[int, list[tuple[int, bytes | int]]]:
                sock.settimeout(2.0)
                latest = None
                deadline = time.monotonic() + 2.0
                while time.monotonic() < deadline:
                    fb, body = _recv_pkt(sock)
                    if (fb >> 4) == 3:
                        topic, pl = _parse_publish_payload(body)
                        if topic == "GlobalUnitStatus":
                            latest = decode_fields(pl)
                            if latest[1][0][1] == exp_ally and latest[6][0][1] == exp_enemy:
                                return latest
                self.assertIsNotNone(latest)
                return latest

            red_units = read_latest_global_unit(red_sock, 6200, 8400)
            blue_units = read_latest_global_unit(blue_sock, 8400, 6200)
            self.assertEqual(red_units[1][0][1], 6200)
            self.assertEqual(red_units[6][0][1], 8400)
            self.assertEqual(blue_units[1][0][1], 8400)
            self.assertEqual(blue_units[6][0][1], 6200)

            before_ammo = self.sim.ensure_robot(3).remaining_ammo
            self.sim._set_zone(self.sim.ensure_robot(3), "supply", True)
            red_sock.sendall(_mqtt_publish_pkt("CommonCommand", uint_field(1, 1) + uint_field(2, 150), pkt_id=99))
            time.sleep(0.2)
            self.assertEqual(self.sim.ensure_robot(3).remaining_ammo, before_ammo + 150)

            red_sock.sendall(_mqtt_publish_pkt("SentryCtrlCommand", uint_field(1, 10), pkt_id=100))
            got_sentry_ack = False
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline:
                fb, body = _recv_pkt(red_sock)
                if (fb >> 4) == 3:
                    topic, pl = _parse_publish_payload(body)
                    if topic == "SentryCtrlResult":
                        f = decode_fields(pl)
                        if f[1][0][1] == 10:
                            got_sentry_ack = True
                            break
            self.assertTrue(got_sentry_ack)
        finally:
            red_sock.close()
            blue_sock.close()

    def test_modes_random_events_and_manual_triggers(self) -> None:
        self._http("/api/mode", {"mode": "auto", "random_events": "high", "speed": 10.0})
        self._http("/api/trigger", {"action": "jump_time", "params": {"elapsed_s": 130}})
        asyncio.run_coroutine_threadsafe(self.sim.step(1.0), self.loop).result(timeout=3.0)
        _, state = self._http("/api/state")
        self.assertGreater(state["simulator"]["elapsed_s"], 130.0)
        self.assertGreater(len(state["simulator"]["events"]), 0)

        self._http("/api/mode", {"mode": "manual", "random_events": "off"})
        self._http("/api/trigger", {"action": "overheat", "params": {"robot_id": 3, "excess": 50}})
        _, state_oh = self._http("/api/state")
        self.assertTrue(state_oh["simulator"]["video_cut"])
        self.assertIn("超热", state_oh["simulator"]["video_cut_reason"])

        self._http("/api/trigger", {"action": "clear_compliance"})
        _, state_ok = self._http("/api/state")
        self.assertFalse(state_ok["simulator"]["video_cut"])

        # 阶段门控与热切换：默认待机也推流；限制为准备~比赛时，未开始应断流。
        self._http("/api/mode", {"video_stages": [1, 2, 3, 4]})
        self._http("/api/trigger", {"action": "set_stage", "params": {"stage": 0}})
        _, state_gate = self._http("/api/state")
        self.assertTrue(state_gate["simulator"]["video_cut"])
        self.assertIn("未开始", state_gate["simulator"]["video_cut_reason"])
        self._http("/api/mode", {"video_stages": [0, 1, 2, 3, 4, 5]})
        _, state_gate_all = self._http("/api/state")
        self.assertFalse(state_gate_all["simulator"]["video_cut"])

        _, probe_res = self._http(
            "/api/probe",
            {
                "host": "127.0.0.1",
                "port": self.broker.actual_port,
                "client_id": "3",
                "username": "rm2027",
                "password": "secret123",
            },
        )
        self.assertTrue(probe_res["ok"])

    def test_standby_default_start_reset_and_web_ui(self) -> None:
        standby_sim = MatchSimulator(seed=7)
        self.assertEqual(standby_sim.stage, 0)
        self.assertFalse(standby_sim.auto_loop)
        self.assertEqual(standby_sim.elapsed_s, 0.0)

        asyncio.run_coroutine_threadsafe(standby_sim.step(2.0), self.loop).result(timeout=3.0)
        self.assertEqual(standby_sim.stage, 0)
        self.assertEqual(standby_sim.elapsed_s, 0.0)

        res_start = asyncio.run_coroutine_threadsafe(
            standby_sim.trigger_manual("start_battle", {}), self.loop
        ).result(timeout=3.0)
        self.assertTrue(res_start["ok"])
        self.assertEqual(standby_sim.stage, 4)

        asyncio.run_coroutine_threadsafe(standby_sim.step(1.0), self.loop).result(timeout=3.0)
        self.assertGreater(standby_sim.elapsed_s, 0.0)

        res_reset = asyncio.run_coroutine_threadsafe(
            standby_sim.trigger_manual("reset", {}), self.loop
        ).result(timeout=3.0)
        self.assertTrue(res_reset["ok"])
        self.assertEqual(standby_sim.stage, 0)
        self.assertEqual(standby_sim.elapsed_s, 0.0)

        with urllib.request.urlopen(f"http://127.0.0.1:{self.web.actual_port}/", timeout=3.0) as resp:
            self.assertEqual(resp.status, 200)
            html = resp.read().decode("utf-8")
            self.assertIn("RM2027 模拟赛事控制中心", html)

        _, state = self._http("/api/state")
        self.assertIn("video_dir", state["video"]["config"])
        self.assertIn("available_files", state["video"])
        self.assertEqual(state["video"]["protocol"]["resolution"], "1920x1080")
        self.assertEqual(state["video"]["protocol"]["fps"], 60)

        status, res = self._http("/api/video", {"width": 1280})
        self.assertEqual(status, 400)
        self.assertFalse(res["ok"])

    def test_match_end_auto_pause_kills_assembly_and_low_yellow_card_rate(self) -> None:
        sim = MatchSimulator(mode="auto", random_events="normal", speed=1.0, start_stage=4, auto_loop=False, seed=19)
        kill_events = 0
        yellow_card_events = 0

        async def run_full_game() -> None:
            nonlocal kill_events, yellow_card_events
            for _ in range(425):
                if sim.stage != 4 or sim.mode == "paused":
                    break
                prev_len = len(sim.event_history)
                await sim.step(1.0)
                new_evs = list(sim.event_history)[prev_len:]
                for ev in new_evs:
                    if ev["event_id"] == 1:
                        kill_events += 1
                    elif ev["event_id"] == 2020:
                        yellow_card_events += 1

        asyncio.run_coroutine_threadsafe(run_full_game(), self.loop).result(timeout=5.0)
        # Match should have ended at 420s (or base destroyed) and auto-paused in settlement stage 5
        self.assertEqual(sim.stage, 5)
        self.assertEqual(sim.mode, "paused")
        self.assertTrue(sim.is_paused)
        self.assertGreaterEqual(sim.red_score + sim.blue_score + (1 if sim.game_result == 3 else 0), 1)
        # Both teams should have progressed tech core assembly to Lv3/Lv4
        self.assertGreaterEqual(sim.teams["red"].tech_level, 3)
        self.assertGreaterEqual(sim.teams["blue"].tech_level, 3)
        # Multiple robot kills should occur, while random yellow cards remain rare
        self.assertGreaterEqual(kill_events, 4)
        self.assertLessEqual(yellow_card_events, 2)


class MatchRuleRegressionTests(unittest.TestCase):
    """回归：阶段图传门控、暂停态合规计时、阶段跳转时间口径、非法判罚参数。"""

    def test_video_stage_gate(self) -> None:
        # 默认待机 stage 0 也推流；结算 stage 5 默认断流。
        self.assertFalse(MatchSimulator(start_stage=0).should_cut_video()[0])
        self.assertFalse(MatchSimulator(start_stage=1).should_cut_video()[0])
        self.assertFalse(MatchSimulator(start_stage=4).should_cut_video()[0])

        sim5 = MatchSimulator(start_stage=5)
        cut5, reason5 = sim5.should_cut_video()
        self.assertTrue(cut5)
        self.assertIn("结算", reason5)

        # 显式只允许准备~比赛中时，待机应断流。
        sim0 = MatchSimulator(start_stage=0)
        sim0.set_video_stages([1, 2, 3, 4])
        cut, reason = sim0.should_cut_video()
        self.assertTrue(cut)
        self.assertIn("未开始", reason)

    def test_paused_yellow_card_expires_with_wall_clock(self) -> None:
        sim = MatchSimulator(mode="paused", start_stage=4)
        asyncio.run(sim.trigger_manual("yellow_card", {"robot_id": 3, "seconds": 2}))
        self.assertEqual(sim.ensure_robot(3).penalty_blind_s, 2.0)
        self.assertTrue(sim.should_cut_video()[0])

        asyncio.run(sim.step(1.1))
        self.assertGreater(sim.ensure_robot(3).penalty_blind_s, 0.0)
        self.assertTrue(sim.should_cut_video()[0])

        asyncio.run(sim.step(1.1))
        self.assertEqual(sim.ensure_robot(3).penalty_blind_s, 0.0)
        self.assertFalse(sim.should_cut_video()[0])

    def test_paused_dart_blind_expires_with_wall_clock(self) -> None:
        sim = MatchSimulator(mode="paused", start_stage=4)
        asyncio.run(sim.trigger_manual("dart_hit", {"firing_team": "red", "target_id": 3}))
        self.assertGreater(sim.teams["blue"].dart_blind_remaining_s, 0.0)

        asyncio.run(sim.step(10.5))
        self.assertEqual(sim.teams["blue"].dart_blind_remaining_s, 0.0)

    def test_negative_penalty_seconds_are_clamped(self) -> None:
        sim = MatchSimulator(mode="paused", start_stage=4)
        asyncio.run(sim.trigger_manual("yellow_card", {"robot_id": 3, "seconds": -5}))
        self.assertEqual(sim.ensure_robot(3).penalty_blind_s, 0.0)
        self.assertFalse(sim.should_cut_video()[0])

    def test_set_stage_resets_stale_clock(self) -> None:
        sim = MatchSimulator(mode="paused", start_stage=4)
        sim.elapsed_s = 300.0
        sim.stage_countdown_s = 120.0

        asyncio.run(sim.trigger_manual("set_stage", {"stage": 0}))
        self.assertEqual(sim.stage, 0)
        self.assertEqual(sim.elapsed_s, 0.0)
        self.assertEqual(sim.stage_countdown_s, 420.0)

        asyncio.run(sim.trigger_manual("set_stage", {"stage": 1, "countdown_s": 15}))
        self.assertEqual(sim.elapsed_s, 0.0)
        self.assertEqual(sim.stage_countdown_s, 15.0)

        asyncio.run(sim.trigger_manual("set_stage", {"stage": 5, "countdown_s": 15}))
        self.assertEqual(sim.elapsed_s, 420.0)
        self.assertEqual(sim.stage_countdown_s, 15.0)


class VideoLinkProtocolTests(unittest.TestCase):
    def test_custom_control_size_limit_and_no_echo(self) -> None:
        sim = MatchSimulator(start_stage=4)
        sess = _FakeSession(robot_id=3)

        async def run() -> None:
            await sim.handle_client_command(sess, "CustomControl", bytes_field(1, b"a" * 61))
            await sim.handle_client_command(sess, "CustomControl", bytes_field(1, b"b" * 60))

        asyncio.run(run())
        self.assertEqual(sim.video_link.stats["custom_control_oversize_dropped"], 1)
        self.assertEqual(sim.video_link.stats["custom_control_rx"], 1)
        self.assertEqual(sess.published, [])

    def test_keyboard_mouse_75hz_rate_limit(self) -> None:
        sim = MatchSimulator(start_stage=4)
        sess = _FakeSession(robot_id=3)

        async def run() -> None:
            for _ in range(100):
                await sim.handle_client_command(sess, "KeyboardMouseControl", uint_field(6, 0))

        asyncio.run(run())
        stats = sim.video_link.stats
        self.assertEqual(stats["keyboard_mouse_rx"] + stats["keyboard_mouse_rate_dropped"], 100)
        self.assertLessEqual(stats["keyboard_mouse_rx"], 3)

    def test_keyboard_mouse_drives_robot_and_expires(self) -> None:
        sim = MatchSimulator(start_stage=4, random_events="off")
        sess = _FakeSession(robot_id=3)
        r = sim.ensure_robot(3)
        r.x, r.y, r.yaw = 10.0, 7.0, 0.0
        r.remaining_ammo = 10
        r.heat = 0.0

        async def run() -> None:
            # W 键前进 + 鼠标 x 转向 + 左键开火
            await sim.handle_client_command(
                sess, "KeyboardMouseControl", uint_field(1, 10) + uint_field(6, 1) + bool_field(4, True)
            )
            await sim.step(0.2)

        asyncio.run(run())
        self.assertGreater(r.x, 10.0)
        self.assertGreater(r.yaw, 0.0)
        self.assertLess(r.remaining_ammo, 10)
        self.assertGreater(r.heat, 0.0)
        self.assertGreater(r.projectiles_fired, 0)

        # 模拟 2 秒无输入后回到自动模式
        sim.video_link._inputs[3].updated_at -= (sim.video_link.MANUAL_TIMEOUT_S + 1.0)
        self.assertIsNone(sim.video_link.manual_input(3))

    def test_per_robot_video_cut_and_ip_isolation(self) -> None:
        sim = MatchSimulator(start_stage=4)
        asyncio.run(sim.trigger_manual("yellow_card", {"robot_id": 3, "seconds": 5}))
        self.assertTrue(sim.should_cut_video_for(3)[0])
        self.assertFalse(sim.should_cut_video_for(103)[0])

        asyncio.run(sim.trigger_manual("module_fault", {"robot_id": 103, "state": 2}))
        cut, reason = sim.should_cut_video_for(103)
        self.assertTrue(cut)
        self.assertIn("安装不规范", reason)

        red = _FakeSession(session_id=1, robot_id=3, peer_ip="10.0.0.1")
        blue = _FakeSession(session_id=2, robot_id=103, peer_ip="10.0.0.2")
        sim.attach_broker(_FakeBroker([red, blue]))
        self.assertFalse(sim.should_send_video_to_ip("10.0.0.1"))
        self.assertFalse(sim.should_send_video_to_ip("10.0.0.2"))
        asyncio.run(sim.trigger_manual("module_fault", {"robot_id": 103, "state": 1}))
        self.assertFalse(sim.should_send_video_to_ip("10.0.0.1"))
        self.assertTrue(sim.should_send_video_to_ip("10.0.0.2"))

    def test_custom_byte_block_per_robot_and_50hz(self) -> None:
        with self.assertRaises(ValueError):
            encode_custom_byte_block(b"x" * 301)

        sim = MatchSimulator(start_stage=4)
        red = _FakeSession(session_id=1, robot_id=3)
        blue = _FakeSession(session_id=2, robot_id=103)
        sim.attach_broker(_FakeBroker([red, blue]))

        bad = asyncio.run(sim.trigger_manual("custom_block", {"robot_id": 3, "text": "x" * 301}))
        self.assertFalse(bad["ok"])
        good = asyncio.run(sim.trigger_manual("custom_block", {"robot_id": 3, "text": "x" * 300}))
        self.assertTrue(good["ok"])

        self.assertEqual(asyncio.run(sim.flush_custom_blocks()), 2)
        red_data = decode_custom_control(red.published[-1][1])["data"]
        blue_data = decode_custom_control(blue.published[-1][1])["data"]
        self.assertEqual(red_data, b"x" * 300)
        self.assertNotEqual(blue_data, b"x" * 300)

        # 同一 20ms 窗口内不得重复发送
        self.assertEqual(asyncio.run(sim.flush_custom_blocks()), 0)
        time.sleep(0.021)
        asyncio.run(sim.trigger_manual("custom_block_clear", {"robot_id": 3}))
        self.assertEqual(asyncio.run(sim.flush_custom_blocks()), 2)
        self.assertNotEqual(decode_custom_control(red.published[-1][1])["data"], b"x" * 300)


class RobotStateAndAmmoTests(unittest.TestCase):
    def test_damage_robot_reduces_hp_and_kills(self) -> None:
        sim = MatchSimulator(start_stage=4, random_events="off")
        r = sim.ensure_robot(3)
        res = asyncio.run(
            sim.trigger_manual(
                "damage_robot", {"robot_id": 3, "damage": 60, "killer_id": 103}
            )
        )
        self.assertTrue(res["ok"])
        self.assertEqual(r.hp, 190)
        self.assertFalse(r.out_of_combat)
        self.assertEqual(r.out_of_combat_countdown, 6)
        self.assertEqual(r.injury["total_damage"], 60)
        self.assertEqual(sim.teams["blue"].total_damage, 60)

        res = asyncio.run(
            sim.trigger_manual("damage_robot", {"robot_id": 3, "damage": 1000})
        )
        self.assertTrue(res["ok"])
        self.assertEqual(r.hp, 0)
        self.assertFalse(r.alive)
        self.assertTrue(r.respawn_pending)

    def test_out_of_combat_countdown_progresses_on_small_ticks(self) -> None:
        sim = MatchSimulator(start_stage=4, random_events="off")
        sim.mode = "manual"  # 关闭自动交火，避免测试期间再次刷新战斗状态
        r = sim.ensure_robot(3)
        r.out_of_combat = False
        r.out_of_combat_countdown = 6.0
        for _ in range(60):
            asyncio.run(sim._advance_state(0.1))
        self.assertTrue(r.out_of_combat)
        self.assertEqual(r.out_of_combat_countdown, 0.0)

    def test_remote_ammo_eligibility_delay_and_cap(self) -> None:
        sim = MatchSimulator(start_stage=4, random_events="off")
        r = sim.ensure_robot(3)
        r.out_of_combat = True
        r.remaining_ammo = 100
        sess = _FakeSession(robot_id=3)

        self.assertTrue(sim._can_remote_ammo(r))
        asyncio.run(
            sim.handle_client_command(sess, "CommonCommand", uint_field(1, 5) + uint_field(2, 100))
        )
        self.assertEqual(sim.teams["red"].economy, 650)
        self.assertEqual(sim.teams["red"].exchanged_17mm, 100)
        self.assertEqual(r.remaining_ammo, 100)
        self.assertEqual(len(sim._pending_remote_ammo[3]), 1)

        sim._tick_remote_exchanges(6.0)
        self.assertEqual(r.remaining_ammo, 200)
        self.assertNotIn(3, sim._pending_remote_ammo)

        # 脱战失效时不接受远程兑换
        r.out_of_combat = False
        before = sim.teams["red"].economy
        asyncio.run(
            sim.handle_client_command(sess, "CommonCommand", uint_field(1, 5) + uint_field(2, 100))
        )
        self.assertEqual(sim.teams["red"].economy, before)

        # 达到队伍上限后 can_remote_ammo 为 false
        r.out_of_combat = True
        sim.teams["red"].exchanged_17mm = 1000
        self.assertFalse(sim._can_remote_ammo(r))

    def test_remote_heal_delay_and_local_ammo_rules(self) -> None:
        sim = MatchSimulator(start_stage=4, random_events="off")
        r = sim.ensure_robot(3)
        r.out_of_combat = True
        r.hp = 100
        sess = _FakeSession(robot_id=3)

        before = sim.teams["red"].economy
        asyncio.run(sim.handle_client_command(sess, "CommonCommand", uint_field(1, 6)))
        self.assertEqual(r.hp, 100)
        self.assertLess(sim.teams["red"].economy, before)
        sim._tick_remote_exchanges(6.0)
        self.assertEqual(r.hp, 250)

        # 17mm 本地兑换必须在兑换区且为 10 的倍数；42mm 按 10 金币/发
        r.remaining_ammo = 0
        sim._set_zone(r, "supply", True)
        sim.teams["red"].economy = 100
        asyncio.run(
            sim.handle_client_command(sess, "CommonCommand", uint_field(1, 1) + uint_field(2, 5))
        )
        self.assertEqual(r.remaining_ammo, 0)
        asyncio.run(
            sim.handle_client_command(sess, "CommonCommand", uint_field(1, 1) + uint_field(2, 20))
        )
        self.assertEqual(r.remaining_ammo, 20)
        self.assertEqual(sim.teams["red"].economy, 80)

        asyncio.run(
            sim.handle_client_command(sess, "CommonCommand", uint_field(1, 2) + uint_field(2, 1))
        )
        self.assertEqual(r.remaining_ammo, 21)
        self.assertEqual(sim.teams["red"].economy, 70)
        self.assertEqual(sim.teams["red"].exchanged_42mm, 1)

    def test_local_exchange_requires_zone_and_zone_buff_persists(self) -> None:
        sim = MatchSimulator(start_stage=4, random_events="off")
        r = sim.ensure_robot(3)
        r.remaining_ammo = 0
        sim.teams["red"].economy = 500

        rejected = sim._common_command(r, 1, 10)
        self.assertFalse(rejected["ok"])
        self.assertEqual(r.remaining_ammo, 0)
        self.assertEqual(sim.teams["red"].economy, 500)

        sim._set_zone(r, "supply", True)
        self.assertTrue(sim.to_dict()["robots"]["3"]["can_local_exchange"])
        # 区域型 Buff(max_time=0) 在区内持续有效，不能被限时 Buff 逻辑清除。
        for _ in range(3):
            asyncio.run(sim._advance_state(1.0))
        self.assertTrue(any(int(b["buff_type"]) == 6 for b in r.buffs))

        accepted = sim._common_command(r, 1, 10)
        self.assertTrue(accepted["ok"])
        self.assertEqual(r.remaining_ammo, 10)
        self.assertEqual(sim.teams["red"].economy, 490)

        sim._set_zone(r, "supply", False)
        self.assertFalse(any(int(b["buff_type"]) == 6 for b in r.buffs))
        rejected_after_leave = sim._common_command(r, 1, 10)
        self.assertFalse(rejected_after_leave["ok"])
        self.assertEqual(r.remaining_ammo, 10)

    def test_respawn_confirm_requires_progress_and_instant_cost(self) -> None:
        sim = MatchSimulator(start_stage=4, random_events="off")
        r = sim.ensure_robot(3)
        r.alive = False
        r.respawn_pending = True
        r.respawn_progress = 0.0
        sim.teams["red"].economy = 1000

        early = sim._common_command(r, 3, 0)
        self.assertFalse(early["ok"])
        self.assertIn("读条未完成", early["error"])
        self.assertFalse(r.alive)

        required = respawn_progress_required(
            sim.elapsed_s, r.prior_instant_respawns, sim.teams[r.team].logistics_lambda()
        )
        r.respawn_progress = required
        confirmed = sim._common_command(r, 3, 0)
        self.assertTrue(confirmed["ok"])
        self.assertTrue(r.alive)
        self.assertEqual(r.hp, r.max_hp)

        r.alive = False
        r.respawn_pending = True
        r.respawn_progress = 0.0
        sim.teams["red"].economy = 0
        before = sim.teams["red"].economy
        poor = sim._common_command(r, 4, 0)
        self.assertFalse(poor["ok"])
        self.assertIn("金币不足", poor["error"])
        self.assertEqual(sim.teams["red"].economy, before)

        sim.teams["red"].economy = 1000
        instant = sim._common_command(r, 4, 0)
        self.assertTrue(instant["ok"])
        self.assertTrue(r.alive)
        self.assertEqual(r.prior_instant_respawns, 1)


class HeavyRobotTests(unittest.TestCase):
    def test_heavy_initial_stats_and_preinstall_defense(self) -> None:
        sim = MatchSimulator(start_stage=4, random_events="off")
        heavy = sim.ensure_robot(1)
        self.assertEqual(heavy.max_hp, 400)
        self.assertEqual(heavy.max_power, 50)
        self.assertEqual(heavy.max_heat, 0)

        sim.elapsed_s = 60.0
        applied = sim._apply_robot_damage(heavy, 100, "small")
        self.assertEqual(applied, 50)
        self.assertEqual(heavy.hp, 350)

        heavy.hp = 400
        sim.elapsed_s = 200.0
        self.assertEqual(sim._apply_robot_damage(heavy, 100, "small"), 100)
        self.assertEqual(heavy.hp, 300)

        heavy.hp = 400
        sim.elapsed_s = 60.0
        sim.teams["red"].heavy_42mm_verified = True
        self.assertEqual(sim._apply_robot_damage(heavy, 100, "small"), 100)

    def test_heavy_level3_team_defense_and_42mm_install(self) -> None:
        sim = MatchSimulator(start_stage=4, random_events="off")
        asyncio.run(sim.trigger_manual("tech_core_step", {"team": "red", "level": 3}))
        t = sim.teams["red"]
        heavy = sim.ensure_robot(1)
        self.assertTrue(t.launcher_installed)
        self.assertFalse(t.heavy_42mm_verified)
        self.assertEqual(heavy.max_hp, 600)
        self.assertEqual(heavy.max_heat, 300)
        self.assertEqual(heavy.cooling_rate, 100.0)
        self.assertAlmostEqual(t.defense_bonus, 0.25)

        infantry = sim.ensure_robot(3)
        self.assertEqual(sim._apply_robot_damage(infantry, 100, "small"), 75)

        t.outpost_hp = 1000
        asyncio.run(sim.trigger_manual("damage_outpost", {"team": "red", "damage": 200}))
        self.assertEqual(t.outpost_hp, 850)

        asyncio.run(sim.trigger_manual("tech_core_step", {"team": "red", "level": 4}))
        self.assertAlmostEqual(t.defense_bonus, 0.5)
        infantry.hp = 250
        self.assertEqual(sim._apply_robot_damage(infantry, 100, "small"), 50)
        asyncio.run(sim.trigger_manual("damage_outpost", {"team": "red", "damage": 200}))
        self.assertEqual(t.outpost_hp, 750)

    def test_heavy_first_42mm_shot_emits_event16(self) -> None:
        sim = MatchSimulator(start_stage=4, random_events="off")
        asyncio.run(sim.trigger_manual("install_42mm", {"team": "red"}))
        heavy = sim.ensure_robot(1)
        asyncio.run(sim._manual_fire(heavy, True))
        t = sim.teams["red"]
        self.assertTrue(t.heavy_42mm_verified)
        self.assertEqual(t.last_42mm_fire_elapsed, sim.elapsed_s)
        self.assertTrue(any(e["event_id"] == 16 for e in sim.event_history))

    def test_heavy_assembly_invincible_and_death_fails(self) -> None:
        sim = MatchSimulator(start_stage=4, random_events="off")
        t = sim.teams["red"]
        heavy = sim.ensure_robot(1)
        t.tech_core_active = True
        t.tech_core_basic_state = 1

        res = asyncio.run(
            sim.trigger_manual("damage_robot", {"robot_id": 1, "damage": 100})
        )
        self.assertFalse(res["ok"])
        self.assertEqual(heavy.hp, 400)

        asyncio.run(sim.trigger_manual("kill_robot", {"victim_id": 1, "killer_id": 103}))
        self.assertFalse(heavy.alive)
        self.assertFalse(t.tech_core_active)
        self.assertEqual(t.tech_core_basic_state, 1)
        self.assertTrue(
            any(e["event_id"] == 15 and e["detail"].startswith("4") for e in sim.event_history)
        )

    def test_assembly_command_state_machine_and_rejections(self) -> None:
        sim = MatchSimulator(start_stage=4, random_events="off")
        sim.mode = "manual"  # 避免 tick 自动完成，便于验证 operation=1 门控
        sim.elapsed_s = 0.0
        t = sim.teams["red"]
        heavy = sim.ensure_robot(1)

        outside = asyncio.run(sim._assembly_command(heavy, 0, 1))
        self.assertFalse(outside["ok"])
        self.assertIn("不在装配区", outside["error"])
        self.assertFalse(t.tech_core_active)

        sim._set_zone(heavy, "assembly", True)
        started = asyncio.run(sim._assembly_command(heavy, 0, 1))
        self.assertTrue(started["ok"])
        self.assertTrue(t.tech_core_active)
        self.assertEqual(t.tech_core_basic_state, 1)

        early_confirm = asyncio.run(sim._assembly_command(heavy, 1, 1))
        self.assertFalse(early_confirm["ok"])
        self.assertIn("尚未到达", early_confirm["error"])
        self.assertEqual(t.tech_level, 0)

        t.tech_core_basic_state = 2
        moving_confirm = asyncio.run(sim._assembly_command(heavy, 1, 1))
        self.assertFalse(moving_confirm["ok"])

        t.tech_core_basic_state = 3
        completed = asyncio.run(sim._assembly_command(heavy, 1, 1))
        self.assertTrue(completed["ok"])
        self.assertEqual(t.tech_level, 1)
        self.assertFalse(t.tech_core_active)

        # 完成后 basic_state 保持 3，但不能再取消或确认上一次装配。
        stale_confirm = asyncio.run(sim._assembly_command(heavy, 1, 1))
        self.assertFalse(stale_confirm["ok"])
        stale_cancel = asyncio.run(sim._assembly_command(heavy, 2, 1))
        self.assertFalse(stale_cancel["ok"])

        # 下一级可以重新开始（不能因 basic_state==3 被误判为进行中）。
        t.tech_core_basic_state = 3
        next_start = asyncio.run(sim._assembly_command(heavy, 0, 2))
        self.assertFalse(next_start["ok"])  # Lv2 尚未解锁（60s）
        sim.elapsed_s = 60.0
        next_start = asyncio.run(sim._assembly_command(heavy, 0, 2))
        self.assertTrue(next_start["ok"])
        self.assertEqual(t.tech_core_target_level, 2)

        cancelled = asyncio.run(sim._assembly_command(heavy, 2, 2))
        self.assertTrue(cancelled["ok"])
        self.assertFalse(t.tech_core_active)
        self.assertEqual(t.tech_core_basic_state, 1)

        wrong_robot = sim.ensure_robot(3)
        sim._set_zone(wrong_robot, "assembly", True)
        denied = asyncio.run(sim._assembly_command(wrong_robot, 0, 1))
        self.assertFalse(denied["ok"])
        self.assertIn("仅重装", denied["error"])

    def test_42mm_armor_shield_requires_recent_heavy_fire(self) -> None:
        sim = MatchSimulator(start_stage=4, random_events="off")
        blue = sim.ensure_robot(103)
        res = asyncio.run(
            sim.trigger_manual(
                "damage_robot",
                {"robot_id": 103, "damage": 100, "damage_type": "large", "killer_id": 1},
            )
        )
        self.assertFalse(res["ok"])
        self.assertIn("42mm", res["error"])

        asyncio.run(sim.trigger_manual("install_42mm", {"team": "red"}))
        t = sim.teams["red"]
        t.last_42mm_fire_elapsed = sim.elapsed_s - 5.0
        res = asyncio.run(
            sim.trigger_manual(
                "damage_robot",
                {"robot_id": 103, "damage": 100, "damage_type": "large", "killer_id": 1},
            )
        )
        self.assertFalse(res["ok"])

        t.last_42mm_fire_elapsed = sim.elapsed_s
        res = asyncio.run(
            sim.trigger_manual(
                "damage_robot",
                {"robot_id": 103, "damage": 100, "damage_type": "large", "killer_id": 1},
            )
        )
        self.assertTrue(res["ok"])
        self.assertEqual(blue.hp, 150)


class VideoStreamerTests(unittest.TestCase):
    def test_official_defaults_and_update_guard(self) -> None:
        cfg = VideoStreamerConfig()
        self.assertEqual((cfg.width, cfg.height, cfg.fps), (1920, 1080, 60))
        streamer = HevcVideoStreamer(VideoStreamerConfig(enabled=False, backend="synthetic"))
        try:
            with self.assertRaises(ValueError):
                streamer.update_config({"width": 1280})
            with self.assertRaises(ValueError):
                streamer.update_config({"height": 720})
            with self.assertRaises(ValueError):
                streamer.update_config({"fps": 30})
            self.assertTrue(streamer.to_dict()["protocol"]["spec_ok"])
        finally:
            streamer.stop()

    def test_synthetic_streamer_60fps_compliance(self) -> None:
        udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        udp_sock.bind(("127.0.0.1", 0))
        udp_port = udp_sock.getsockname()[1]
        streamer = HevcVideoStreamer(
            VideoStreamerConfig(
                enabled=True,
                target_host="127.0.0.1",
                target_port=udp_port,
                backend="synthetic",
            )
        )
        streamer.start()
        try:
            deadline = time.monotonic() + 1.5
            while time.monotonic() < deadline and streamer.frames_sent < 55:
                time.sleep(0.05)
            state = streamer.to_dict()
            self.assertGreaterEqual(streamer.frames_sent, 55)
            self.assertTrue(state["protocol"]["spec_ok"])
            self.assertTrue(state["protocol"]["fps_ok"])
            self.assertEqual(state["protocol"]["resolution"], "1920x1080")
        finally:
            streamer.stop()
            udp_sock.close()

    def test_packetize_and_annexb_au_splitting(self) -> None:
        payload = bytes(range(256)) * 12
        pkts = packetize_hevc_frame(42, payload[:3000])
        self.assertEqual(len(pkts), 3)
        reassembled = bytearray()
        for idx, pkt in enumerate(pkts):
            self.assertLessEqual(len(pkt), 1400)
            fno, frag, total = struct.unpack(">HHI", pkt[:8])
            self.assertEqual(fno, 42)
            self.assertEqual(frag, idx)
            self.assertEqual(total, 3000)
            reassembled.extend(pkt[8:])
        self.assertEqual(bytes(reassembled), payload[:3000])

        f1 = b"\x00\x00\x00\x01\x46\x01\x10" + b"\x00\x00\x00\x01\x40\x01\x0c\x01" + b"\x00\x00\x00\x01\x26\x01\xaf\x08"
        f2 = b"\x00\x00\x00\x01\x46\x01\x20" + b"\x00\x00\x00\x01\x02\x01\xd0\x08"
        stream = f1 + f2
        pos = 0

        def reader(n: int) -> bytes:
            nonlocal pos
            out = stream[pos : pos + n]
            pos += len(out)
            return out

        aus = list(iter_annexb_access_units(reader))
        self.assertEqual(len(aus), 2)
        self.assertEqual(inspect_hevc_frame(aus[0]), (True, True))
        self.assertEqual(inspect_hevc_frame(aus[1]), (False, False))

    def test_udp_streamer_and_compliance_cut(self) -> None:
        udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        udp_sock.bind(("127.0.0.1", 0))
        udp_port = udp_sock.getsockname()[1]
        udp_sock.settimeout(1.5)

        cut_flag = False
        streamer = HevcVideoStreamer(
            VideoStreamerConfig(
                enabled=True,
                target_host="127.0.0.1",
                target_port=udp_port,
                backend="synthetic",
                fps=20,
            ),
            is_cut_callback=lambda: (cut_flag, "超热" if cut_flag else ""),
        )
        streamer.start()
        try:
            pkt, _ = udp_sock.recvfrom(2048)
            fno, frag, total = struct.unpack(">HHI", pkt[:8])
            self.assertGreaterEqual(fno, 1)
            self.assertEqual(frag, 0)
            self.assertEqual(len(pkt) - 8, total)

            cut_flag = True
            time.sleep(0.15)
            while True:
                try:
                    udp_sock.recvfrom(2048)
                except (TimeoutError, OSError):
                    break
            sent_before = streamer.packets_sent
            time.sleep(0.15)
            self.assertEqual(streamer.packets_sent, sent_before)

            cut_flag = False
            pkt2, _ = udp_sock.recvfrom(2048)
            self.assertGreater(len(pkt2), 8)
        finally:
            streamer.stop()
            udp_sock.close()

    def test_directory_video_streamer_empty_hevc_and_next_cycle(self) -> None:
        udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        udp_sock.bind(("127.0.0.1", 0))
        udp_port = udp_sock.getsockname()[1]
        udp_sock.settimeout(2.5)

        with tempfile.TemporaryDirectory() as tmpdir:
            vdir = Path(tmpdir)
            streamer = HevcVideoStreamer(
                VideoStreamerConfig(
                    enabled=True,
                    target_host="127.0.0.1",
                    target_port=udp_port,
                    backend="auto",
                    video_dir=str(vdir),
                    fps=30,
                )
            )
            streamer.start()
            try:
                deadline = time.monotonic() + 2.0
                while time.monotonic() < deadline and streamer.active_backend != "waiting_files":
                    time.sleep(0.05)
                self.assertEqual(streamer.active_backend, "waiting_files")
                self.assertEqual(streamer.last_error, "")

                raw_frames = (SYNTHETIC_VPS_SPS_PPS + SYNTHETIC_IDR + b"\x11" * 24 + SYNTHETIC_TRAIL + b"\x22" * 16) * 15
                (vdir / "01.hevc").write_bytes(raw_frames)
                (vdir / "02.hevc").write_bytes(raw_frames)

                pkt, _ = udp_sock.recvfrom(2048)
                self.assertGreater(len(pkt), 8)
                self.assertEqual(streamer.current_file, "01.hevc")
                self.assertEqual(len(streamer.to_dict()["available_files"]), 2)

                res = streamer.update_config({"action": "next"})
                self.assertEqual(res["current_file"], "02.hevc")
                deadline = time.monotonic() + 2.0
                while time.monotonic() < deadline and streamer.frames_sent < 3:
                    time.sleep(0.05)
                pkt2, _ = udp_sock.recvfrom(2048)
                self.assertGreater(len(pkt2), 8)
                self.assertEqual(streamer.current_file, "02.hevc")
            finally:
                streamer.stop()
                udp_sock.close()

    def test_directory_video_streamer_real_mp4_gstreamer(self) -> None:
        if "gstreamer" not in detect_available_backends():
            self.skipTest("gstreamer x265enc not installed")

        udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        udp_sock.bind(("127.0.0.1", 0))
        udp_port = udp_sock.getsockname()[1]
        udp_sock.settimeout(4.0)

        with tempfile.TemporaryDirectory() as tmpdir:
            vdir = Path(tmpdir) / "中文 测试目录"
            vdir.mkdir()
            mp4 = vdir / "demo.mp4"
            subprocess.run(
                [
                    "gst-launch-1.0",
                    "-q",
                    "videotestsrc",
                    "num-buffers=30",
                    "!",
                    "video/x-raw,width=320,height=240,framerate=30/1",
                    "!",
                    "x265enc",
                    "speed-preset=ultrafast",
                    "tune=zerolatency",
                    "!",
                    "h265parse",
                    "!",
                    "mp4mux",
                    "!",
                    "filesink",
                    f"location={mp4}",
                ],
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=10,
            )

            streamer = HevcVideoStreamer(
                VideoStreamerConfig(
                    enabled=True,
                    target_host="127.0.0.1",
                    target_port=udp_port,
                    backend="auto",
                    video_dir=str(vdir),
                    width=640,
                    height=360,
                    fps=30,
                    bitrate_kbps=1200,
                )
            )
            streamer.start()
            try:
                pkt, _ = udp_sock.recvfrom(2048)
                fno, frag, total = struct.unpack(">HHI", pkt[:8])
                self.assertGreaterEqual(fno, 1)
                self.assertGreaterEqual(frag, 0)
                self.assertGreater(total, 0)
                self.assertEqual(streamer.active_backend, "gstreamer")
                self.assertEqual(streamer.current_file, "demo.mp4")
            finally:
                streamer.stop()
                udp_sock.close()


class StandalonePackagingAndConfigTests(unittest.TestCase):
    def test_config_file_loading_and_cli_override_priority(self) -> None:
        example_path = ROOT_DIR / "config.example.json"
        data = load_config_file(str(example_path))
        parser = build_parser()

        # Without explicit CLI flags -> keeps config.example.json values
        args_plain = parser.parse_args([])
        cfg_plain = merge_settings(data, args_plain)
        self.assertEqual(cfg_plain["host"], "127.0.0.1")
        self.assertEqual(cfg_plain["port"], 3333)
        self.assertEqual(cfg_plain["match"]["stage"], 0)
        self.assertEqual(cfg_plain["video"]["video_dir"], "videos")
        self.assertEqual(cfg_plain["video"]["width"], 1920)
        self.assertEqual(cfg_plain["video"]["height"], 1080)
        self.assertEqual(cfg_plain["video"]["fps"], 60)
        self.assertEqual(cfg_plain["auth"]["mode"], "open")

        # Explicit CLI flags override config.json values cleanly
        args_override = parser.parse_args(
            [
                "--host",
                "0.0.0.0",
                "--port",
                "18884",
                "--stage",
                "4",
                "--mode",
                "manual",
                "--video-bitrate",
                "9000",
                "--require-auth",
                "--video-dir",
                "/tmp/custom_videos",
            ]
        )
        cfg_override = merge_settings(data, args_override)
        self.assertEqual(cfg_override["host"], "0.0.0.0")
        self.assertEqual(cfg_override["port"], 18884)
        self.assertEqual(cfg_override["match"]["stage"], 4)
        self.assertEqual(cfg_override["match"]["mode"], "manual")
        self.assertEqual(cfg_override["video"]["bitrate_kbps"], 9000)
        self.assertEqual(cfg_override["video"]["video_dir"], "/tmp/custom_videos")
        self.assertEqual(cfg_override["auth"]["mode"], "required")
        # Non-overridden fields remain from config.example.json
        self.assertEqual(cfg_override["control_port"], 18885)

    def test_video_spec_is_locked_to_official_profile(self) -> None:
        parser = build_parser()
        with self.assertRaises(ValueError):
            merge_settings(
                {"video": {"width": 1280, "height": 720, "fps": 30}},
                parser.parse_args([]),
            )
        with self.assertRaises(ValueError):
            merge_settings(
                {"video": {"width": 1920, "height": 1080, "fps": 30}},
                parser.parse_args([]),
            )
        cfg = merge_settings({}, parser.parse_args(["--no-video"]))
        self.assertFalse(cfg["video"]["enabled"])

    def test_video_stage_cli_and_config(self) -> None:
        parser = build_parser()

        cfg = merge_settings({}, parser.parse_args(["--video-stages", "4"]))
        self.assertEqual(cfg["match"]["video_stages"], [4])

        cfg = merge_settings({}, parser.parse_args(["--video-stages", "all"]))
        self.assertEqual(cfg["match"]["video_stages"], [0, 1, 2, 3, 4, 5])

        cfg = merge_settings({}, parser.parse_args(["--video-stages", "1-3,5"]))
        self.assertEqual(cfg["match"]["video_stages"], [1, 2, 3, 5])

        cfg = merge_settings({"match": {"video_stages": [0, 4]}}, parser.parse_args([]))
        self.assertEqual(cfg["match"]["video_stages"], [0, 4])

    def test_standalone_diagnostics_works_without_terminal_config(self) -> None:
        report = build_full_diagnostics(
            listen_host="127.0.0.1",
            mqtt_port=3333,
            control_port=18885,
            auth=AuthConfig(),
            video_cfg=VideoStreamerConfig(),
            audit_records=[],
            active_sessions=[],
            terminal_config_path=None,
        )
        self.assertFalse(report["terminal_config"]["found"])
        self.assertEqual(report["client_connect_info"]["mqtt_host"], "127.0.0.1")
        self.assertEqual(report["client_connect_info"]["mqtt_port"], 3333)
        self.assertEqual(report["simulator"]["video_dir"], "videos")
        self.assertTrue(report["recommended_command"].startswith("rm2027-sim --probe"))

    def test_cli_version_and_diagnose_and_run_py_launcher(self) -> None:
        self.assertEqual(cli_main(["--version"]), 0)
        self.assertEqual(cli_main(["--config", str(ROOT_DIR / "config.example.json"), "--diagnose"]), 0)

        res = subprocess.run(
            [sys.executable, str(ROOT_DIR / "run.py"), "--version"],
            capture_output=True,
            text=True,
            timeout=5,
            check=True,
        )
        self.assertIn(__version__, res.stdout)


if __name__ == "__main__":
    unittest.main()
