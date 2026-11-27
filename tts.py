import asyncio
import os
import platform
import shutil
import tempfile
from dataclasses import dataclass
from enum import IntEnum
from typing import Optional
import edge_tts

VOICE = "ko-KR-SunHiNeural"
SPEECH_RATE = "+10%"


class SpeechPriority(IntEnum):
    NORMAL = 1    # 경로 안내, 목적지 후보 안내
    CRITICAL = 2  # 긴급 위험 경고 (기존 안내 즉시 중단 및 복귀)


@dataclass
class SpeechTask:
    text: str
    priority: SpeechPriority
    is_navigation: bool = False  # CRITICAL 종료 후 재개할 경로 안내인지 여부


def get_audio_command(file_path: str) -> list[str]:
    """macOS, Android(Termux), Linux 환경에 맞는 오디오 재생 명령어를 반환합니다."""
    if platform.system() == "Darwin":
        return ["afplay", file_path]

    is_termux = "com.termux" in os.environ.get("PREFIX", "")
    if is_termux or shutil.which("play-audio"):
        return ["play-audio", file_path]

    return ["mpg123", "-q", file_path]


class TTSManager:
    """
    단일 프로세스 내에서 판단 로직(DecisionEngine)과 연결되는 비동기 TTS 매니저.
    - CRITICAL 입력 시: 재생 중인 일반 안내를 즉시 강제 종료 후 보류(pending)하고 경고 재생
    - WARNING 입력 시: 현재 아무것도 재생 중이지 않을 때만 1회 출력
    """

    def __init__(self):
        self._normal_queue: asyncio.Queue[SpeechTask] = asyncio.Queue(maxsize=3)
        self._critical_queue: asyncio.Queue[SpeechTask] = asyncio.Queue(maxsize=3)
        self._wake_event = asyncio.Event()

        self._current_task: Optional[SpeechTask] = None
        self._current_proc: Optional[asyncio.subprocess.Process] = None
        self._paused_nav_task: Optional[SpeechTask] = None
        self._is_critical_active: bool = False
        self._worker_task: Optional[asyncio.Task] = None

    @property
    def is_speaking(self) -> bool:
        """현재 음성 합성 또는 오디오 재생이 진행 중인지 여부"""
        return self._current_task is not None

    def start(self):
        """백그라운드 TTS 워커 시작"""
        if self._worker_task is None or self._worker_task.done():
            self._worker_task = asyncio.create_task(self._worker_loop())

    async def stop(self):
        """백그라운드 TTS 워커 종료"""
        if self._current_proc and self._current_proc.returncode is None:
            self._current_proc.terminate()
        if self._worker_task:
            self._worker_task.cancel()

    def set_critical_state(self, is_critical: bool):
        """
        판단 로직에서 CRITICAL 지속/해제 상태를 알려줄 때 호출.
        CRITICAL이 해제(False)되면 보류해 두었던 경로 안내를 재개합니다.
        """
        self._is_critical_active = is_critical
        if not is_critical and self._paused_nav_task is not None:
            self._wake_event.set()

    def enqueue_critical(self, text: str):
        """긴급 경고 음성 요청 (즉시 기존 음성 중단)"""
        self._is_critical_active = True

        # 현재 일반 안내가 재생 중이면 즉시 프로세스 중단 및 경로 안내 백업
        if self._current_task and self._current_task.priority == SpeechPriority.NORMAL:
            if self._current_task.is_navigation:
                self._paused_nav_task = self._current_task
            if self._current_proc and self._current_proc.returncode is None:
                try:
                    self._current_proc.terminate()
                except ProcessLookupError:
                    pass

        if self._critical_queue.full():
            try:
                self._critical_queue.get_nowait()
                self._critical_queue.task_done()
            except asyncio.QueueEmpty:
                pass

        self._critical_queue.put_nowait(SpeechTask(text=text, priority=SpeechPriority.CRITICAL))
        self._wake_event.set()

    def enqueue_warning(self, text: str) -> bool:
        """
        주의(WARNING) 음성 요청.
        현재 재생 중이거나 대기 중인 음성이 없을 때만 큐에 넣고 True 반환.
        """
        if self.is_speaking or not self._normal_queue.empty() or not self._critical_queue.empty():
            return False

        self._normal_queue.put_nowait(SpeechTask(text=text, priority=SpeechPriority.NORMAL, is_navigation=False))
        self._wake_event.set()
        return True

    def enqueue_normal(self, text: str, is_navigation: bool = False):
        """경로 안내 및 목적지 후보 안내 요청"""
        task = SpeechTask(text=text, priority=SpeechPriority.NORMAL, is_navigation=is_navigation)

        # 새로운 경로 안내가 들어오면 기존 보류된 경로 안내는 최신 내용으로 덮어씀
        if is_navigation and self._is_critical_active:
            self._paused_nav_task = task
            return

        if self._normal_queue.full():
            try:
                self._normal_queue.get_nowait()
                self._normal_queue.task_done()
            except asyncio.QueueEmpty:
                pass

        self._normal_queue.put_nowait(task)
        self._wake_event.set()

    async def _speak_text(self, text: str):
        communicate = edge_tts.Communicate(text, VOICE, rate=SPEECH_RATE)
        with tempfile.NamedTemporaryFile(delete=False, suffix=".mp3") as tmp_file:
            temp_path = tmp_file.name

        try:
            await communicate.save(temp_path)
            # 합성 도중 CRITICAL 인터럽트가 걸렸다면 재생하지 않고 즉시 탈출
            if self._current_task and self._current_task.priority == SpeechPriority.NORMAL and self._is_critical_active:
                return

            cmd = get_audio_command(temp_path)
            self._current_proc = await asyncio.create_subprocess_exec(*cmd)
            await self._current_proc.wait()
        finally:
            self._current_proc = None
            if os.path.exists(temp_path):
                os.remove(temp_path)

    async def _worker_loop(self):
        while True:
            # 1순위: CRITICAL 경고 큐
            if not self._critical_queue.empty():
                task = self._critical_queue.get_nowait()
                self._current_task = task
                try:
                    print(f"[TTS 긴급 출력]: {task.text}")
                    await self._speak_text(task.text)
                except Exception as e:
                    print(f"CRITICAL TTS 오류: {e}")
                finally:
                    self._current_task = None
                    self._critical_queue.task_done()
                continue

            # 2순위: CRITICAL 상황 종료 후 보류되었던 경로 안내 복귀
            if not self._is_critical_active and self._paused_nav_task is not None:
                task = self._paused_nav_task
                self._paused_nav_task = None
                self._current_task = task
                try:
                    print(f"[TTS 경로 안내 재개]: {task.text}")
                    await self._speak_text(task.text)
                except Exception as e:
                    print(f"경로 안내 재개 오류: {e}")
                finally:
                    self._current_task = None
                continue

            # 3순위: 일반 안내(경로 안내 / 목적지 후보 / WARNING)
            if not self._normal_queue.empty() and not self._is_critical_active:
                task = self._normal_queue.get_nowait()
                self._current_task = task
                try:
                    print(f"[TTS 출력]: {task.text}")
                    await self._speak_text(task.text)
                except Exception as e:
                    print(f"TTS 재생 오류: {e}")
                finally:
                    self._current_task = None
                    self._normal_queue.task_done()
                continue

            # 처리할 작업이 없으면 이벤트 대기
            self._wake_event.clear()
            await self._wake_event.wait()
