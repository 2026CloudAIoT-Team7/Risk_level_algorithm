# 전체 흐름 조율 메인 컨트롤러

import time
from typing import Any, Dict, List, Optional, Tuple

from comm_clients import DestinationSearchClient, ESP32VibrationClient, NavStompClient
from config import HazardConfig
from hazard_evaluator import HazardEvaluator, RiskLevel
from tts import TTSManager


class DecisionEngine:
    """
    YOLO(함수 호출), 경로 안내(STOMP), 목적지 후보(HTTPS)를 통합 조율하여
    TTS 음성 출력과 ESP32 MQTT 진동 제어를 수행하는 메인 엔진
    """

    def __init__(self, config: Optional[HazardConfig] = None):
        self.config = config or HazardConfig()
        self.evaluator = HazardEvaluator(self.config)
        self.tts = TTSManager()
        self.mqtt_client = ESP32VibrationClient()
        self.dest_client = DestinationSearchClient()
        self.stomp_client = NavStompClient(
            on_guidance_callback=lambda sentence: self.tts.enqueue_normal(sentence, is_navigation=True)
        )

        # 중복 TTS 방지용 상태 기록
        self._warned_track_keys: set[Tuple[Any, str]] = set()
        self._last_critical_spoken: Dict[Tuple[Any, str], float] = {}

    def start(self):
        """백그라운드 워커 및 통신 클라이언트 시작"""
        self.tts.start()
        self.mqtt_client.connect()
        self.stomp_client.connect()

    async def stop(self):
        """모든 연결 및 워커 안전 종료"""
        self.stomp_client.disconnect()
        self.mqtt_client.disconnect()
        await self.tts.stop()

    async def search_and_announce_destinations(self, query: str) -> List[str]:
        """목적지 검색 HTTPS 요청 후 후보 5개를 순번을 붙여 TTS로 출력"""
        results = await self.dest_client.fetch_candidates(query)
        if not results:
            self.tts.enqueue_normal("검색된 목적지 후보가 없습니다.", is_navigation=False)
            return []

        phrases = [f"{idx}번, {name}." for idx, name in enumerate(results, start=1)]
        self.tts.enqueue_normal(" ".join(phrases), is_navigation=False)
        return results

    def evaluate_yolo(self, tracking_data: Dict[str, Any]) -> Dict[str, Any]:
        """YOLO 모듈에서 매 프레임 직접 호출하는 통합 위험도 판단 메서드"""
        eval_result = self.evaluator.evaluate(tracking_data)

        request_id: str = eval_result["request_id"]
        timestamp_sec: float = eval_result["timestamp"]
        risk_level: RiskLevel = eval_result["risk_level"]
        hazard_type: str = eval_result["hazard_type"]
        top_hazard: Optional[Dict[str, Any]] = eval_result["top_hazard"]
        tts_sentence: Optional[str] = eval_result["tts_sentence"]
        active_track_ids: set = eval_result["active_track_ids"]

        # 화면에서 벗어난 트랙은 WARNING 기발화 목록에서 제거
        self._warned_track_keys = {
            key for key in self._warned_track_keys if key[0] in active_track_ids
        }

        # 1) MQTT 진동 명령 발행 (상태 전이 또는 1초 ACK 미수신 시)
        mqtt_sent = self.mqtt_client.send_vibration_if_needed(request_id, int(risk_level))

        # 2) TTS 음성 출력 제어
        if risk_level == RiskLevel.SAFE or top_hazard is None:
            self.tts.set_critical_state(False)
        elif risk_level == RiskLevel.CRITICAL:
            self.tts.set_critical_state(True)
            track_key = (top_hazard["track_id"], hazard_type)
            now = time.monotonic()
            if (now - self._last_critical_spoken.get(track_key, 0.0)) >= self.config.critical_tts_cooldown_sec:
                if tts_sentence:
                    self.tts.enqueue_critical(tts_sentence)
                self._last_critical_spoken[track_key] = now
        else:
            # WARNING
            self.tts.set_critical_state(False)
            track_key = (top_hazard["track_id"], hazard_type)
            if track_key not in self._warned_track_keys and tts_sentence:
                if self.tts.enqueue_warning(tts_sentence):
                    self._warned_track_keys.add(track_key)

        return {
            "feedback_id": request_id,
            "timestamp": timestamp_sec,
            "risk_level": risk_level.name,
            "hazard_type": hazard_type,
            "interrupt_current": risk_level == RiskLevel.CRITICAL,
            "vibration": {
                "enabled": risk_level > RiskLevel.SAFE,
                "pattern_id": int(risk_level),
            },
            "mqtt_published": mqtt_sent,
        }