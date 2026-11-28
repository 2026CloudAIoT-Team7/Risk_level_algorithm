# 환경 설정 및 임계값 관리

from dataclasses import dataclass
from datetime import timedelta, timezone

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
MQTT_ACK_TIMEOUT_SEC = 1.0  # 1초 내 ACK 미수신 시 미확인 기록

# 3. 목적지 후보 검색 HTTPS API
DESTINATION_API_BASE_URL = "https://example.com"  # 실제 서버 주소로 변경
DESTINATION_SEARCH_PATH = "/destination/search"

# 4. TTS 음성 설정
TTS_VOICE = "ko-KR-SunHiNeural"
TTS_SPEECH_RATE = "+10%"
# =======================================================


@dataclass
class HazardConfig:
    walking_speed_mps: float = 4.0 / 3.6  # 사람 걷는 속도 기준 (4 km/h -> 약 1.111 m/s)
    vehicle_max_dist_m: float = 10.0
    person_check_dist_m: float = 5.0
    crowd_min_count: int = 3
    static_obstacle_max_dist_m: float = 3.0
    animal_max_dist_m: float = 3.0
    center_bearing_threshold_deg: float = 10.0
    ignored_paths: tuple = ("leaving", "clear")
    critical_tts_cooldown_sec: float = 3.5  # 동일 CRITICAL 객체 반복 발화 쿨다운