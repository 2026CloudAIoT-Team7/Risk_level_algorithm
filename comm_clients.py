# MQTT, STOMP, HTTPS 외부 통신 전담

import json
import time
from typing import Any, Callable, Dict, List, Optional, Tuple

import aiohttp
import paho.mqtt.client as mqtt
import stomp

from config import (
    ANNOUNCE_INTERVAL_SEC,
    DESTINATION_API_BASE_URL,
    DESTINATION_SEARCH_PATH,
    MQTT_ACK_TIMEOUT_SEC,
    MQTT_ACK_TOPIC,
    MQTT_CMD_TOPIC,
    MQTT_HOST,
    MQTT_PORT,
    STOMP_DEST,
    STOMP_HOST,
    STOMP_PASS,
    STOMP_PORT,
    STOMP_USER,
)

TURN_TYPES = {
    11: "STRAIGHT", 12: "TURN_LEFT", 13: "TURN_RIGHT", 14: "U_TURN",
    16: "TURN_LEFT", 17: "TURN_LEFT", 18: "TURN_RIGHT", 19: "TURN_RIGHT",
    125: "OVERPASS", 126: "UNDERPASS", 127: "STAIRS", 128: "RAMP",
    129: "STAIRS_AND_RAMP", 211: "CROSSWALK", 212: "CROSSWALK_LEFT",
    213: "CROSSWALK_RIGHT", 214: "CROSSWALK_LEFT", 215: "CROSSWALK_LEFT",
    216: "CROSSWALK_RIGHT", 217: "CROSSWALK_RIGHT", 218: "ELEVATOR",
    233: "STRAIGHT",
}

INSTRUCTION_TEXT_MAP = {
    "STRAIGHT": "직진입니다",
    "TURN_LEFT": "좌회전입니다",
    "TURN_RIGHT": "우회전입니다",
    "U_TURN": "유턴입니다",
    "OVERPASS": "육교 진입입니다",
    "UNDERPASS": "지하보도 진입입니다",
    "STAIRS": "계단입니다",
    "RAMP": "경사로입니다",
    "STAIRS_AND_RAMP": "계단 및 경사로입니다",
    "CROSSWALK": "횡단보도입니다",
    "CROSSWALK_LEFT": "좌측 횡단보도입니다",
    "CROSSWALK_RIGHT": "우측 횡단보도입니다",
    "ELEVATOR": "엘리베이터 이용입니다",
}


class ESP32VibrationClient:
    """ESP32-C6 MQTT 진동 명령 발행 및 ACK(QoS 1) 수신 관리"""

    def __init__(self, host: str = MQTT_HOST, port: int = MQTT_PORT):
        self.host = host
        self.port = port
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        self.client.on_connect = self._on_connect
        self.client.on_message = self._on_message

        self._pending_acks: Dict[str, float] = {}
        self._unconfirmed_ids: set[str] = set()
        self._last_published_level: int = 0
        self._last_command_confirmed: bool = True

    def connect(self):
        self.client.connect(self.host, self.port, keepalive=60)
        self.client.loop_start()

    def disconnect(self):
        self.client.loop_stop()
        self.client.disconnect()

    def _on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code == 0:
            print(f"✅ MQTT 브로커 연결 완료 ({self.host}:{self.port})")
            client.subscribe(MQTT_ACK_TOPIC, qos=1)
        else:
            print(f"❌ MQTT 연결 실패: {reason_code}")

    def _on_message(self, client, userdata, msg):
        if msg.topic != MQTT_ACK_TOPIC:
            return
        try:
            ack = json.loads(msg.payload.decode("utf-8"))
            req_id = ack.get("request_id")
            status = ack.get("status")
            duplicate = ack.get("duplicate", False)
            reason = ack.get("reason", "")

            if req_id in self._pending_acks:
                del self._pending_acks[req_id]
                self._unconfirmed_ids.discard(req_id)

            if status == "applied":
                self._last_command_confirmed = True
                print(f"📳 [ESP32 ACK 확인]: {req_id} 적용됨 (duplicate={duplicate})")
            else:
                self._last_command_confirmed = False
                print(f"⚠️ [ESP32 ACK 거절]: {req_id} 거절됨 (reason={reason})")
        except Exception as e:
            print(f"⚠️ MQTT ACK 파싱 오류: {e}")

    def check_timeouts(self):
        """발행 후 1초 이내 ACK가 오지 않은 명령을 미확인으로 기록"""
        now = time.monotonic()
        expired_ids = [
            req_id for req_id, sent_time in self._pending_acks.items()
            if (now - sent_time) > MQTT_ACK_TIMEOUT_SEC
        ]
        for req_id in expired_ids:
            del self._pending_acks[req_id]
            self._unconfirmed_ids.add(req_id)
            self._last_command_confirmed = False
            print(f"⏱️ [ESP32 ACK 타임아웃(1s)]: {req_id} 미확인 기록됨")

    def send_vibration_if_needed(self, request_id: str, target_level: int) -> Optional[Dict[str, Any]]:
        """상태 전이 또는 1초 ACK 미수신 시 MQTT QoS 1, retain=False로 발행"""
        self.check_timeouts()

        state_changed = target_level != self._last_published_level
        needs_retry = (target_level > 0) and (not self._last_command_confirmed)

        if not (state_changed or needs_retry):
            return None

        payload = {
            "request_id": request_id,
            "level": target_level,
        }
        self.client.publish(
            MQTT_CMD_TOPIC,
            payload=json.dumps(payload),
            qos=1,
            retain=False,
        )

        self._pending_acks[request_id] = time.monotonic()
        self._last_published_level = target_level
        self._last_command_confirmed = False
        print(f"📤 [MQTT 진동 명령 발행]: {payload}")
        return payload


class NavStompClient(stomp.ConnectionListener):
    """RabbitMQ STOMP 경로 안내 수신 클라이언트"""

    def __init__(
        self,
        on_guidance_callback: Callable[[str], None],
        host: str = STOMP_HOST,
        port: int = STOMP_PORT,
        interval_sec: float = ANNOUNCE_INTERVAL_SEC,):
        self.on_guidance_callback = on_guidance_callback
        self.host = host
        self.port = port
        self.interval_sec = interval_sec
        self.conn: Optional[stomp.Connection] = None

        self.last_announced_time = 0.0
        self.last_event_key = ""

    def connect(self):
        self.conn = stomp.Connection([(self.host, self.port)])
        self.conn.set_listener("", self)
        self.conn.connect(STOMP_USER, STOMP_PASS, wait=True)
        self.conn.subscribe(destination=STOMP_DEST, id="nav-decision-sub", ack="auto")
        print(f"📡 STOMP 구독 시작 ({self.host}:{self.port} -> {STOMP_DEST})")

    def disconnect(self):
        if self.conn and self.conn.is_connected():
            self.conn.disconnect()

    def on_error(self, frame):
        print(f"❌ RabbitMQ STOMP 오류: {frame.body}")

    def on_disconnected(self):
        print("⚠️ RabbitMQ STOMP 연결이 종료되었습니다.")

    def _normalize_turn_type(self, raw_type) -> str:
        if isinstance(raw_type, int) or (isinstance(raw_type, str) and raw_type.isdigit()):
            return TURN_TYPES.get(int(raw_type), "STRAIGHT")
        return str(raw_type) if raw_type else "STRAIGHT"

    def _build_guidance_sentence(self, payload: dict) -> Tuple[str, str]:
        status = payload.get("status", "")
        if status == "OFFROUTE":
            return "경로를 이탈하여 재탐색합니다.", "OFFROUTE"
        if status == "ARRIVED":
            return "목적지에 도착했습니다. 안내를 종료합니다.", "ARRIVED"
        if status == "NAVIGATING":
            rem_dist = payload.get("remaining_distance_m")
            next_inst = payload.get("next_instruction", {})
            norm_type = self._normalize_turn_type(next_inst.get("type"))
            inst_dist = next_inst.get("distance_m")
            action_phrase = INSTRUCTION_TEXT_MAP.get(norm_type, "진행 방향을 확인하세요")

            parts = []
            if rem_dist is not None:
                parts.append(f"도착지까지 약 {int(rem_dist)}미터 남았습니다.")
            if inst_dist is not None:
                parts.append(f"{int(inst_dist)}미터 앞에서 {action_phrase}.")
            else:
                parts.append(f"잠시 후 {action_phrase}.")
            return " ".join(parts), f"NAVIGATING_{norm_type}"
        return "", ""

    def on_message(self, frame):
        try:
            data = json.loads(frame.body)
            sentence, event_key = self._build_guidance_sentence(data)
            if not sentence:
                return

            now = time.monotonic()
            is_state_changed = event_key != self.last_event_key
            is_interval_passed = (now - self.last_announced_time) >= self.interval_sec

            if not (is_state_changed or is_interval_passed):
                return

            self.last_announced_time = now
            self.last_event_key = event_key
            self.on_guidance_callback(sentence)
        except Exception as e:
            print(f"⚠️ STOMP 메시지 처리 오류: {e}")


class DestinationSearchClient:
    """목적지 후보 HTTPS 검색 클라이언트"""

    def __init__(self, base_url: str = DESTINATION_API_BASE_URL, path: str = DESTINATION_SEARCH_PATH):
        self.url = f"{base_url}{path}"

    async def fetch_candidates(self, query: str) -> List[str]:
        """GET /destination/search 요청 후 search_results[] 최대 5개 반환"""
        async with aiohttp.ClientSession() as session:
            async with session.get(self.url, params={"query": query}, timeout=5.0) as resp:
                resp.raise_for_status()
                data = await resp.json()
        return data.get("search_results", [])[:5]