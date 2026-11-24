import asyncio
import json
import os
import platform
import shutil
import tempfile
import time
import edge_tts
import stomp

# ================= RabbitMQ STOMP 설정 영역 =================
STOMP_HOST = "localhost"        # 서버가 외부 PC/클라우드면 해당 IP로 변경
STOMP_PORT = 61613              # RabbitMQ STOMP 기본 포트
STOMP_USER = "guest"            # 외부 IP 접속 시 팀원이 발급한 계정으로 변경 필요
STOMP_PASS = "guest"
STOMP_DEST = "/topic/location"  # 구독 경로

ANNOUNCE_INTERVAL_SEC = 10.0    # 음성 안내 출력 주기 (초, 기본값 10초)

VOICE = "ko-KR-SunHiNeural"
SPEECH_RATE = "+10%"
# ==========================================================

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
    """macOS, Android(Termux), Linux 환경에 맞는 오디오 재생 명령어를 반환합니다."""
    if platform.system() == "Darwin":
        return ["afplay", file_path]

    is_termux = "com.termux" in os.environ.get("PREFIX", "")
    if is_termux or shutil.which("play-audio"):
        return ["play-audio", file_path]

    return ["mpg123", "-q", file_path]


def normalize_turn_type(raw_type) -> str:
    if isinstance(raw_type, int) or (isinstance(raw_type, str) and raw_type.isdigit()):
        return TURN_TYPES.get(int(raw_type), "STRAIGHT")
    return str(raw_type) if raw_type else "STRAIGHT"


def build_guidance_sentence(payload: dict) -> tuple[str, str]:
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
    while True:
        sentence = await queue.get()
        try:
            print(f"[TTS 출력]: {sentence}")
            await speak_text(sentence)
        except Exception as e:
            print(f"TTS 재생 오류: {e}")
        finally:
            queue.task_done()


class NavStompListener(stomp.ConnectionListener):
    """RabbitMQ STOMP 브로커로부터 메시지를 수신해 TTS 큐로 넘기는 리스너"""

    def __init__(self, loop: asyncio.AbstractEventLoop, queue: asyncio.Queue, interval_sec: float):
        self.loop = loop
        self.queue = queue
        self.interval_sec = interval_sec
        self.last_announced_time = 0.0
        self.last_event_key = ""

    def on_error(self, frame):
        print(f"RabbitMQ STOMP 오류: {frame.body}")

    def on_disconnected(self):
        print("RabbitMQ STOMP 연결이 종료되었습니다.")

    def on_message(self, frame):
        try:
            data = json.loads(frame.body)
            sentence, event_key = build_guidance_sentence(data)

            if not sentence:
                return

            now = time.monotonic()
            elapsed = now - last_announced_time if hasattr(self, "last_announced_time") else now

            is_state_changed = event_key != self.last_event_key
            is_interval_passed = (now - self.last_announced_time) >= self.interval_sec

            if not (is_state_changed or is_interval_passed):
                return

            self.last_announced_time = now
            self.last_event_key = event_key

            self.loop.call_soon_threadsafe(self._enqueue_latest, sentence)

        except json.JSONDecodeError:
            print(f"잘못된 JSON 형식 수신: {frame.body}")
        except Exception as e:
            print(f"메시지 처리 중 오류: {e}")

    def _enqueue_latest(self, sentence: str):
        if self.queue.full():
            try:
                self.queue.get_nowait()
                self.queue.task_done()
            except asyncio.QueueEmpty:
                pass
        self.queue.put_nowait(sentence)


async def main():
    loop = asyncio.get_running_loop()
    tts_queue = asyncio.Queue(maxsize=1)
    worker_task = asyncio.create_task(tts_worker(tts_queue))

    conn = stomp.Connection([(STOMP_HOST, STOMP_PORT)])
    listener = NavStompListener(loop, tts_queue, ANNOUNCE_INTERVAL_SEC)
    conn.set_listener("", listener)

    print(f"RabbitMQ STOMP({STOMP_HOST}:{STOMP_PORT}) 연결 중... 구독: '{STOMP_DEST}'")
    conn.connect(STOMP_USER, STOMP_PASS, wait=True)
    conn.subscribe(destination=STOMP_DEST, id="nav-tts-sub", ack="auto")
    print("구독 완료. 음성 안내 대기 중...")

    try:
        while conn.is_connected():
            await asyncio.sleep(1)
    finally:
        conn.disconnect()
        worker_task.cancel()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n프로그램을 종료합니다.")
