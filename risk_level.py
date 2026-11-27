import asyncio
import json
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import IntEnum
from typing import Any, Dict, List, Optional, Tuple

import aiohttp
import paho.mqtt.client as mqtt
import stomp

from tts import TTSManager

# 한국 표준시 (UTC+9)
KST = timezone(timedelta(hours=9))

# ================= 통신 및 브로커 설정 =================
# 1. RabbitMQ STOMP (경로 안내 수신)
STOMP_HOST = "localhost"
STOMP_PORT = 61613
STOMP_USER = "guest"
STOMP_PASS = "guest"
STOMP_DEST = "/topic/location"
ANNOUNCE_INTERVAL_SEC = 10.0

# 2. MQTT (ESP32-C6 진동 제어 및 ACK 수신)
MQTT_HOST = "localhost"
MQTT_PORT = 1883
MQTT_CMD_TOPIC = "wasd/v2/glasses-01/commands/vibration"
MQTT_ACK_TOPIC = "wasd/v2/glasses-01/events/vibration"
MQTT_ACK_TIMEOUT_SEC = 1.0  # 1초 내 ACK 미수신 시 미확인 처리 후 다음 판단에 재발행

# 3. 목적지 후보 검색 HTTPS/HTTP API
DESTINATION_API_BASE_URL = "https://example.com"  # 실제 서버 주소로 변경
DESTINATION_SEARCH_PATH = "/destination/search"
# =======================================================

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

# 한국어 객체명 및 주격 조사(이/가) 매핑
OBJECT_KO_MAP = {
    "person": ("보행자", "가"),
    "bicycle": ("자전거", "가"),
    "car": ("차량", "이"),
    "motorcycle": ("오토바이", "가"),
    "bus": ("버스", "가"),
    "truck": ("트럭", "이"),
    "fire hydrant": ("소화전", "이"),
    "stop sign": ("표지판", "이"),
    "dog": ("강아지", "가"),
}


class RiskLevel(IntEnum):
    SAFE = 0
    WARNING = 1
    CRITICAL = 2


@dataclass
class HazardConfig:
    walking_speed_mps: float = 4.0 / 3.6  # 4 km/h -> 약 1.111 m/s
    vehicle_max_dist_m: float = 10.0
    person_check_dist_m: float = 5.0
    crowd_min_count: int = 3
    static_obstacle_max_dist_m: float = 3.0
    animal_max_dist_m: float = 3.0
    center_bearing_threshold_deg: float = 10.0
    ignored_paths: tuple = ("leaving", "clear")
    critical_tts_cooldown_sec: float = 3.5  # 동일 CRITICAL 객체 반복 발화 방지 쿨다운


class ESP32VibrationClient:
    """ESP32-C6 MQTT 진동 명령 발행 및 ACK(QoS 1) 수신 관리 클래스"""

    def __init__(self, host: str, port: int):
        self.host = host
        self.port = port
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        self.client.on_connect = self._on_connect
        self.client.on_message = self._on_message

        # ACK 추적 상태
        self._pending_acks: Dict[str, float] = {}       # request_id -> 발행 시각(monotonic)
        self._unconfirmed_ids: set[str] = set()         # 1초 내 ACK 못 받은 ID
        self._last_published_level: int = 0             # 직전에 발행한 진동 level (0, 1, 2)
        self._last_command_confirmed: bool = True       # 직전 명령 ACK 수신 여부

    def connect(self):
        self.client.connect(self.host, self.port, keepalive=60)
        self.client.loop_start()

    def disconnect(self):
        self.client.loop_stop()
        self.client.disconnect()

    def _on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code == 0:
            print(f"MQTT 브로커 연결 완료 ({self.host}:{self.port})")
            client.subscribe(MQTT_ACK_TOPIC, qos=1)
        else:
            print(f"MQTT 연결 실패: {reason_code}")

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
                print(f"[ESP32 ACK 확인]: {req_id} 적용됨 (duplicate={duplicate})")
            else:
                self._last_command_confirmed = False
                print(f"[ESP32 ACK 거절]: {req_id} 거절됨 (reason={reason})")
        except Exception as e:
            print(f"MQTT ACK 파싱 오류: {e}")

    def check_timeouts(self):
        """발행 후 1초 이내 ACK가 오지 않은 명령을 미확인(unconfirmed)으로 기록"""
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
        """
        상태 전이(또는 직전 명령 미확인) 시에만 MQTT QoS 1, retain=False로 명령 발행.
        - SAFE(0)는 CRITICAL(2)이나 WARNING(1)에서 SAFE(0)로 변환된 순간에만 발행
        """
        self.check_timeouts()

        state_changed = target_level != self._last_published_level
        needs_retry = (target_level > 0) and (not self._last_command_confirmed)

        if not (state_changed or needs_retry):
            return None

        payload = {
            "request_id": request_id,  # 1~48자 영문/숫자/밑줄/하이픈
            "level": target_level,     # 0: 정지, 1: 약, 2: 강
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
        print(f"[MQTT 진동 명령 발행]: {payload}")
        return payload


class NavStompListener(stomp.ConnectionListener):
    """RabbitMQ STOMP 경로 안내 수신 리스너"""

    def __init__(self, tts_manager: TTSManager, interval_sec: float):
        self.tts_manager = tts_manager
        self.interval_sec = interval_sec
        self.last_announced_time = 0.0
        self.last_event_key = ""

    def on_error(self, frame):
        print(f"RabbitMQ STOMP 오류: {frame.body}")

    def on_disconnected(self):
        print("RabbitMQ STOMP 연결이 종료되었습니다.")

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
            self.tts_manager.enqueue_normal(sentence, is_navigation=True)
        except Exception as e:
            print(f"STOMP 메시지 처리 오류: {e}")


class DecisionEngine:
    """
    3가지 입력(YOLO 함수 호출, STOMP 경로 안내, HTTPS 목적지 후보)을 통합 판단하여
    TTS 음성 출력과 ESP32 MQTT 진동 제어를 수행하는 메인 엔진
    """

    VEHICLE_CLASSES = {"car", "motorcycle", "bus", "truck"}
    BICYCLE_CLASSES = {"bicycle"}
    STATIC_OBSTACLE_CLASSES = {"fire hydrant", "stop sign"}
    ANIMAL_CLASSES = {"dog"}

    def __init__(self, config: Optional[HazardConfig] = None):
        self.config = config or HazardConfig()
        self.tts = TTSManager()
        self.mqtt_client = ESP32VibrationClient(MQTT_HOST, MQTT_PORT)
        self.stomp_conn: Optional[stomp.Connection] = None

        self._current_date_str: str = ""
        self._seq_counter: int = 0

        # 중복 TTS 방지용 상태 기록
        self._warned_track_keys: set[Tuple[Any, str]] = set()
        self._last_critical_spoken: Dict[Tuple[Any, str], float] = {}

    def start(self):
        """TTS 워커, MQTT 클라이언트, STOMP 구독 시작"""
        self.tts.start()
        self.mqtt_client.connect()

        self.stomp_conn = stomp.Connection([(STOMP_HOST, STOMP_PORT)])
        listener = NavStompListener(self.tts, ANNOUNCE_INTERVAL_SEC)
        self.stomp_conn.set_listener("", listener)
        self.stomp_conn.connect(STOMP_USER, STOMP_PASS, wait=True)
        self.stomp_conn.subscribe(destination=STOMP_DEST, id="nav-decision-sub", ack="auto")
        print(f"STOMP 구독 시작 ({STOMP_HOST}:{STOMP_PORT} -> {STOMP_DEST})")

    async def stop(self):
        """모든 연결 안전 종료"""
        if self.stomp_conn and self.stomp_conn.is_connected():
            self.stomp_conn.disconnect()
        self.mqtt_client.disconnect()
        await self.tts.stop()

    # ------------------------------------------------------------------
    # 1. 목적지 후보 검색 (HTTPS GET /destination/search -> search_results[])
    # ------------------------------------------------------------------
    async def search_and_announce_destinations(self, query: str) -> List[str]:
        """목적지 검색 요청 시 HTTPS로 후보 5개를 받아 TTS로 출력"""
        url = f"{DESTINATION_API_BASE_URL}{DESTINATION_SEARCH_PATH}"
        params = {"query": query}

        async with aiohttp.ClientSession() as session:
            async with session.get(url, params=params, timeout=5.0) as resp:
                resp.raise_for_status()
                data = await resp.json()

        results: List[str] = data.get("search_results", [])[:5]
        if not results:
            self.tts.enqueue_normal("검색된 목적지 후보가 없습니다.", is_navigation=False)
            return []

        phrases = [f"{idx}번, {name}." for idx, name in enumerate(results, start=1)]
        full_sentence = " ".join(phrases)
        self.tts.enqueue_normal(full_sentence, is_navigation=False)
        return results

    # ------------------------------------------------------------------
    # 2. YOLO 추적 결과 위험도 판단 (함수 직접 호출)
    # ------------------------------------------------------------------
    def _generate_request_id(self, timestamp_sec: float) -> str:
        """fb_YYYYMMDD_XXXX 형식의 고유 ID 생성 (KST 기준 날짜 변경 시 초기화)"""
        dt = datetime.fromtimestamp(timestamp_sec, tz=KST)
        date_str = dt.strftime("%Y%m%d")

        if date_str != self._current_date_str:
            self._current_date_str = date_str
            self._seq_counter = 1
        else:
            self._seq_counter += 1

        return f"fb_{date_str}_{self._seq_counter:04d}"

    def _get_direction_ko(self, bearing_deg: Optional[float]) -> str:
        if bearing_deg is None:
            return "전방에"
        if bearing_deg < -self.config.center_bearing_threshold_deg:
            return "좌측에"
        if bearing_deg > self.config.center_bearing_threshold_deg:
            return "우측에"
        return "전방에"

    def _build_hazard_tts_sentence(self, hazard: Dict[str, Any]) -> str:
        """'방향 + 객체 + 상태(위치 or 접근)' 형식의 한국어 안내 문장 생성"""
        direction = self._get_direction_ko(hazard.get("bearing_deg"))
        cls_name = hazard.get("class_name", "")
        h_type = hazard.get("hazard_type", "")

        obj_name, particle = OBJECT_KO_MAP.get(cls_name, ("장애물", "이"))

        if h_type == "CROWD_AHEAD":
            return f"{direction} 보행자가 밀집해 있습니다."

        if h_type in ("APPROACHING_BICYCLE", "APPROACHING_VEHICLE", "APPROACHING_PERSON"):
            return f"{direction} {obj_name}{particle} 접근 중입니다."

        return f"{direction} {obj_name}{particle} 위치하고 있습니다."

    def evaluate_yolo(self, tracking_data: Dict[str, Any]) -> Dict[str, Any]:
        """
        YOLO 모듈에서 매 프레임 직접 호출하는 함수.
        위험도를 평가하고, 필요 시 MQTT 진동 명령 발행 및 TTS 음성 출력을 트리거합니다.
        """
        frames = tracking_data.get("frames", [])
        timestamp_sec = (
            float(frames[-1].get("timestamp", datetime.now(tz=KST).timestamp()))
            if frames else float(datetime.now(tz=KST).timestamp())
        )
        request_id = self._generate_request_id(timestamp_sec)

        tracks = tracking_data.get("tracks", []) if tracking_data.get("success", False) else []
        valid_tracks = [
            t for t in tracks
            if t.get("reliable", False) and t.get("path") not in self.config.ignored_paths
        ]

        # 현재 프레임에 없는 트랙은 WARNING 기발화 목록에서 정리 (재진입 시 다시 안내 가능하도록)
        active_track_ids = {t.get("track_id") for t in valid_tracks}
        self._warned_track_keys = {
            key for key in self._warned_track_keys if key[0] in active_track_ids
        }

        candidates: List[Dict[str, Any]] = []
        nearby_persons: List[Dict[str, Any]] = []
        walk_speed = self.config.walking_speed_mps

        for track in valid_tracks:
            tid = track.get("track_id")
            cls_name = track.get("class_name", "")
            dist = track.get("distance_m")
            speed = track.get("closing_speed_mps", 0.0)
            ttc = track.get("ttc_s")
            bearing = track.get("bearing_deg", 0.0)

            if dist is None:
                continue

            # 1. 자전거 (10m 이내)
            if cls_name in self.BICYCLE_CLASSES and dist <= self.config.vehicle_max_dist_m:
                is_approaching = speed > walk_speed
                candidates.append({
                    "track_id": tid,
                    "class_name": cls_name,
                    "risk_level": RiskLevel.CRITICAL if is_approaching else RiskLevel.WARNING,
                    "hazard_type": "APPROACHING_BICYCLE" if is_approaching else "STOPPED_BICYCLE",
                    "ttc_s": ttc,
                    "distance_m": dist,
                    "bearing_deg": bearing,
                })

            # 2. 자동차/오토바이/버스/트럭 (10m 이내)
            elif cls_name in self.VEHICLE_CLASSES and dist <= self.config.vehicle_max_dist_m:
                is_approaching = speed > walk_speed
                candidates.append({
                    "track_id": tid,
                    "class_name": cls_name,
                    "risk_level": RiskLevel.CRITICAL if is_approaching else RiskLevel.WARNING,
                    "hazard_type": "APPROACHING_VEHICLE" if is_approaching else "STOPPED_VEHICLE",
                    "ttc_s": ttc,
                    "distance_m": dist,
                    "bearing_deg": bearing,
                })

            # 3. 정적 장애물 (3m 이내)
            elif cls_name in self.STATIC_OBSTACLE_CLASSES and dist <= self.config.static_obstacle_max_dist_m:
                candidates.append({
                    "track_id": tid,
                    "class_name": cls_name,
                    "risk_level": RiskLevel.WARNING,
                    "hazard_type": "OBSTACLE_AHEAD",
                    "ttc_s": ttc,
                    "distance_m": dist,
                    "bearing_deg": bearing,
                })

            # 4. 동물 (3m 이내)
            elif cls_name in self.ANIMAL_CLASSES and dist <= self.config.animal_max_dist_m:
                candidates.append({
                    "track_id": tid,
                    "class_name": cls_name,
                    "risk_level": RiskLevel.WARNING,
                    "hazard_type": "ANIMAL_AHEAD",
                    "ttc_s": ttc,
                    "distance_m": dist,
                    "bearing_deg": bearing,
                })

            # 5. 보행자 (5m 이내)
            elif cls_name == "person" and dist <= self.config.person_check_dist_m:
                nearby_persons.append(track)
                if speed > walk_speed:
                    candidates.append({
                        "track_id": tid,
                        "class_name": cls_name,
                        "risk_level": RiskLevel.WARNING,
                        "hazard_type": "APPROACHING_PERSON",
                        "ttc_s": ttc,
                        "distance_m": dist,
                        "bearing_deg": bearing,
                    })

        # 보행자 3명 이상 밀집 판단
        if len(nearby_persons) >= self.config.crowd_min_count:
            closest_p = min(nearby_persons, key=lambda x: x.get("distance_m", float("inf")))
            candidates.append({
                "track_id": "crowd",
                "class_name": "person",
                "risk_level": RiskLevel.WARNING,
                "hazard_type": "CROWD_AHEAD",
                "ttc_s": closest_p.get("ttc_s"),
                "distance_m": closest_p.get("distance_m"),
                "bearing_deg": closest_p.get("bearing_deg", 0.0),
            })

        # 위험 요소 없음 -> SAFE 처리
        if not candidates:
            self.tts.set_critical_state(False)
            mqtt_sent = self.mqtt_client.send_vibration_if_needed(request_id, int(RiskLevel.SAFE))
            return {
                "feedback_id": request_id,
                "timestamp": timestamp_sec,
                "risk_level": "SAFE",
                "hazard_type": "PATH_CLEAR",
                "interrupt_current": False,
                "vibration": {"enabled": False, "pattern_id": 0},
                "mqtt_published": mqtt_sent,
            }

        # 우선순위 정렬: CRITICAL > WARNING > SAFE -> ttc_s 짧은 순 -> distance_m 가까운 순
        def sort_key(item: Dict[str, Any]):
            ttc_val = item["ttc_s"]
            valid_ttc = ttc_val if (ttc_val is not None and ttc_val > 0) else float("inf")
            dist_val = item["distance_m"] if item["distance_m"] is not None else float("inf")
            return (-int(item["risk_level"]), valid_ttc, dist_val)

        top = min(candidates, key=sort_key)
        risk_level: RiskLevel = top["risk_level"]
        hazard_type: str = top["hazard_type"]
        track_key = (top["track_id"], hazard_type)
        now = time.monotonic()

        # 1) MQTT 진동 명령 발행 (상태 변경 또는 1초 ACK 미수신 시)
        mqtt_sent = self.mqtt_client.send_vibration_if_needed(request_id, int(risk_level))

        # 2) TTS 음성 출력 제어
        if risk_level == RiskLevel.CRITICAL:
            self.tts.set_critical_state(True)
            last_spoken = self._last_critical_spoken.get(track_key, 0.0)
            if (now - last_spoken) >= self.config.critical_tts_cooldown_sec:
                sentence = self._build_hazard_tts_sentence(top)
                self.tts.enqueue_critical(sentence)
                self._last_critical_spoken[track_key] = now
        else:
            # WARNING
            self.tts.set_critical_state(False)
            if track_key not in self._warned_track_keys:
                sentence = self._build_hazard_tts_sentence(top)
                # 현재 경로 안내나 다른 음성을 출력 중이지 않을 때만 1회 출력
                if self.tts.enqueue_warning(sentence):
                    self._warned_track_keys.add(track_key)

        return {
            "feedback_id": request_id,
            "timestamp": timestamp_sec,
            "risk_level": risk_level.name,
            "hazard_type": hazard_type,
            "interrupt_current": risk_level == RiskLevel.CRITICAL,
            "vibration": {
                "enabled": True,
                "pattern_id": int(risk_level),
            },
            "mqtt_published": mqtt_sent,
        }
