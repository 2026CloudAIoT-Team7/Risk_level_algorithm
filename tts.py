import asyncio
import json
import os
import platform
import shutil
import tempfile
import time
import aiomqtt
import edge_tts

# ================= 설정 영역 =================
MQTT_BROKER = "localhost"  # MQTT 브로커 주소
MQTT_PORT = 1883
MQTT_TOPIC = "navigation/guidance"  # 구독 토픽

ANNOUNCE_INTERVAL_SEC = 10.0  # 음성 안내 출력 주기 (초 단위, 기본값 10초)

VOICE = "ko-KR-SunHiNeural"
SPEECH_RATE = "+10%"
# ============================================

TURN_TYPES = {
    11: "STRAIGHT",
    12: "TURN_LEFT",
    13: "TURN_RIGHT",
    14: "U_TURN",
    16: "TURN_LEFT",
    17: "TURN_LEFT",
    18: "TURN_RIGHT",
    19: "TURN_RIGHT",
    125: "OVERPASS",
    126: "UNDERPASS",
    127: "STAIRS",
    128: "RAMP",
    129: "STAIRS_AND_RAMP",
    211: "CROSSWALK",
    212: "CROSSWALK_LEFT",
    213: "CROSSWALK_RIGHT",
    214: "CROSSWALK_LEFT",
    215: "CROSSWALK_LEFT",
    216: "CROSSWALK_RIGHT",
    217: "CROSSWALK_RIGHT",
    218: "ELEVATOR",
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


def get_audio_command(file_path: str) -> list[str]:
    """실행 환경(macOS, Android Termux, Linux)에 맞는 오디오 재생 명령어를 반환합니다."""
    system = platform.system()

    # 1. macOS
    if system == "Darwin":
        return ["afplay", file_path]

    # 2. Android (Termux 환경 감지 또는 play-audio 명령어 존재 시)
    is_termux = "com.termux" in os.environ.get("PREFIX", "")
    if is_termux or shutil.which("play-audio"):
        return ["play-audio", file_path]

    # 3. 일반 Linux (Ubuntu, Raspberry Pi 등)
    return ["mpg123", "-q", file_path]


def normalize_turn_type(raw_type) -> str:
    """숫자 코드 또는 문자열 type을 표준 방향 키로 변환합니다."""
    if isinstance(raw_type, int) or (isinstance(raw_type, str) and raw_type.isdigit()):
        return TURN_TYPES.get(int(raw_type), "STRAIGHT")
    return str(raw_type) if raw_type else "STRAIGHT"


def build_guidance_sentence(payload: dict) -> tuple[str, str]:
    """
    수신된 JSON 페이로드를 안내 문장과 현재 안내 이벤트 키로 변환합니다.
    Returns: (안내 문장, 이벤트 식별 키)
    """
    status = payload.get("status", "")

    if status == "OFFROUTE":
        return "경로를 이탈하여 재탐색합니다.", "OFFROUTE"

    if status == "ARRIVED":
        return "목적지에 도착했습니다. 안내를 종료합니다.", "ARRIVED"

    if status == "NAVIGATING":
        rem_dist = payload.get("remaining_distance_m")
        next_inst = payload.get("next_instruction", {})
        norm_type = normalize_turn_type(next_inst.get("type"))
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


async def speak_text(text: str):
    """edge-tts로 음성을 생성해 OS에 맞는 플레이어로 재생 후 즉시 삭제합니다."""
    communicate = edge_tts.Communicate(text, VOICE, rate=SPEECH_RATE)

    with tempfile.NamedTemporaryFile(delete=False, suffix=".mp3") as tmp_file:
        temp_path = tmp_file.name

    try:
        await communicate.save(temp_path)
        cmd = get_audio_command(temp_path)
        process = await asyncio.create_subprocess_exec(*cmd)
        await process.wait()
    finally:
        if os.path.exists(temp_path):
            os.remove(temp_path)


async def tts_worker(queue: asyncio.Queue):
    """큐에서 문장을 꺼내 겹치지 않게 순차 재생하는 워커"""
    while True:
        sentence = await queue.get()
        try:
            print(f"🔊 [TTS 출력]: {sentence}")
            await speak_text(sentence)
        except Exception as e:
            print(f"❌ TTS 재생 오류: {e}")
        finally:
            queue.task_done()


async def mqtt_listener(interval_sec: float = ANNOUNCE_INTERVAL_SEC):
    """설정된 주기(interval_sec)마다 음성 안내를 큐에 전달합니다."""
    tts_queue = asyncio.Queue(maxsize=1)
    worker_task = asyncio.create_task(tts_worker(tts_queue))

    last_announced_time = 0.0
    last_event_key = ""

    print(
        f"📡 MQTT 브로커({MQTT_BROKER}:{MQTT_PORT}) 연결 중... "
        f"토픽: '{MQTT_TOPIC}' | 안내 주기: {interval_sec}초"
    )

    try:
        async with aiomqtt.Client(hostname=MQTT_BROKER, port=MQTT_PORT) as client:
            await client.subscribe(MQTT_TOPIC)
            print("구독 완료. 메시지 대기 중...")

            async for message in client.messages:
                try:
                    raw_payload = message.payload.decode("utf-8")
                    data = json.loads(raw_payload)
                    sentence, event_key = build_guidance_sentence(data)

                    if not sentence:
                        continue

                    now = time.monotonic()
                    elapsed = now - last_announced_time

                    is_state_changed = event_key != last_event_key
                    is_interval_passed = elapsed >= interval_sec

                    if not (is_state_changed or is_interval_passed):
                        continue

                    if tts_queue.full():
                        try:
                            tts_queue.get_nowait()
                            tts_queue.task_done()
                        except asyncio.QueueEmpty:
                            pass

                    await tts_queue.put(sentence)
                    last_announced_time = now
                    last_event_key = event_key

                except json.JSONDecodeError:
                    print(f"잘못된 JSON 형식 수신: {message.payload}")
                except Exception as e:
                    print(f"메시지 처리 중 오류: {e}")
    finally:
        worker_task.cancel()


if __name__ == "__main__":
    try:
        asyncio.run(mqtt_listener(ANNOUNCE_INTERVAL_SEC))
    except KeyboardInterrupt:
        print("\n프로그램을 종료합니다.")