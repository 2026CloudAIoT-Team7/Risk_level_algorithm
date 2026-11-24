from dataclasses import dataclass
from datetime import datetime, timezone, timedelta
from enum import IntEnum
from typing import Any, Dict, List, Optional

# 한국 표준시 (UTC+9)
KST = timezone(timedelta(hours=9))

class RiskLevel(IntEnum):
    SAFE = 0
    WARNING = 1
    CRITICAL = 2


@dataclass
class HazardConfig:
    # 차량 / 자전거 접근 임계값
    vehicle_max_dist_m: float = 10.0

    # 보행자 경고 임계값
    person_check_dist_m: float = 5.0
    crowd_min_count: int = 3
    person_fast_speed_mps: float = 1.5

    # 정적 장애물 및 동물 경고 임계값
    static_obstacle_max_dist_m: float = 3.0
    animal_max_dist_m: float = 3.0

    # 무시할 경로 상태
    ignored_paths: tuple = ("leaving", "clear")


class HazardEvaluator:
    VEHICLE_CLASSES = {"car", "motorcycle", "bus", "truck"}
    BICYCLE_CLASSES = {"bicycle"}
    STATIC_OBSTACLE_CLASSES = {"fire hydrant", "stop sign"}
    ANIMAL_CLASSES = {"dog"}

    def __init__(self, config: Optional[HazardConfig] = None):
        self.config = config or HazardConfig()
        self._current_date_str: str = ""
        self._seq_counter: int = 0

    def _generate_feedback_id(self, timestamp_sec: float) -> str:
        """fb_YYYYMMDD_XXXX 형태의 순차 증가 ID 생성 (KST 기준 날짜 변경 시 초기화)"""
        dt = datetime.fromtimestamp(timestamp_sec, tz=KST)
        date_str = dt.strftime("%Y%m%d")

        if date_str != self._current_date_str:
            self._current_date_str = date_str
            self._seq_counter = 1
        else:
            self._seq_counter += 1

        return f"fb_{date_str}_{self._seq_counter:04d}"

    def _extract_timestamp(self, ipc_data: Dict[str, Any]) -> float:
        """최신 프레임의 timestamp(초 단위) 추출"""
        frames = ipc_data.get("frames", [])
        if frames:
            return float(frames[-1].get("timestamp", datetime.now(tz=KST).timestamp()))
        return float(datetime.now(tz=KST).timestamp())

    def evaluate(self, ipc_data: Dict[str, Any]) -> Dict[str, Any]:
        """IPC 입력 데이터를 분석하여 단일 최고 우선순위 위험 판단 결과 반환"""
        timestamp_sec = self._extract_timestamp(ipc_data)
        feedback_id = self._generate_feedback_id(timestamp_sec)

        # 수신 실패 또는 트랙 부재 시 즉시 SAFE 반환
        if not ipc_data.get("success", False):
            return self._build_output(feedback_id, timestamp_sec, RiskLevel.SAFE, "PATH_CLEAR")

        tracks = ipc_data.get("tracks", [])
        valid_tracks = [
            t for t in tracks
            if t.get("reliable", False) and t.get("path") not in self.config.ignored_paths
        ]

        candidates: List[Dict[str, Any]] = []
        nearby_persons: List[Dict[str, Any]] = []

        for track in valid_tracks:
            cls_name = track.get("class_name", "")
            dist = track.get("distance_m")
            speed = track.get("closing_speed_mps", 0.0)
            ttc = track.get("ttc_s")

            if dist is None:
                continue

            # 1. 자전거 접근 (CRITICAL)
            if cls_name in self.BICYCLE_CLASSES:
                if dist <= self.config.vehicle_max_dist_m and speed > 0:
                    candidates.append({
                        "risk_level": RiskLevel.CRITICAL,
                        "hazard_type": "APPROACHING_BICYCLE",
                        "ttc_s": ttc,
                        "distance_m": dist,
                    })

            # 2. 자동차/오토바이/버스/트럭 접근 (CRITICAL)
            elif cls_name in self.VEHICLE_CLASSES:
                if dist <= self.config.vehicle_max_dist_m and speed > 0:
                    candidates.append({
                        "risk_level": RiskLevel.CRITICAL,
                        "hazard_type": "APPROACHING_VEHICLE",
                        "ttc_s": ttc,
                        "distance_m": dist,
                    })

            # 3. 정적 장애물 (WARNING)
            elif cls_name in self.STATIC_OBSTACLE_CLASSES:
                if dist <= self.config.static_obstacle_max_dist_m:
                    candidates.append({
                        "risk_level": RiskLevel.WARNING,
                        "hazard_type": "OBSTACLE_AHEAD",
                        "ttc_s": ttc,
                        "distance_m": dist,
                    })

            # 4. 동물 (WARNING)
            elif cls_name in self.ANIMAL_CLASSES:
                if dist <= self.config.animal_max_dist_m:
                    candidates.append({
                        "risk_level": RiskLevel.WARNING,
                        "hazard_type": "ANIMAL_AHEAD",
                        "ttc_s": ttc,
                        "distance_m": dist,
                    })

            # 5. 보행자 수집 (밀집도 및 빠른 접근 별도 평가)
            elif cls_name == "person":
                if dist <= self.config.person_check_dist_m:
                    nearby_persons.append(track)
                    if speed >= self.config.person_fast_speed_mps:
                        candidates.append({
                            "risk_level": RiskLevel.WARNING,
                            "hazard_type": "CROWD_OR_FAST_PERSON",
                            "ttc_s": ttc,
                            "distance_m": dist,
                        })

        # 5-1. 보행자 밀집 판단 (기준 거리 내 N명 이상일 경우 가장 가까운 보행자 기준 추가)
        if len(nearby_persons) >= self.config.crowd_min_count:
            closest_person = min(nearby_persons, key=lambda x: x.get("distance_m", float("inf")))
            candidates.append({
                "risk_level": RiskLevel.WARNING,
                "hazard_type": "CROWD_OR_FAST_PERSON",
                "ttc_s": closest_person.get("ttc_s"),
                "distance_m": closest_person.get("distance_m"),
            })

        # 위험 후보가 없으면 SAFE (PATH_CLEAR) 반환
        if not candidates:
            return self._build_output(feedback_id, timestamp_sec, RiskLevel.SAFE, "PATH_CLEAR")

        # 다중 위험 우선순위 정렬:
        # 1) risk_level 높은 순 (-risk_level)
        # 2) ttc_s 짧은 순 (None이거나 0 이하인 경우 후순위 처리)
        # 3) distance_m 가까운 순
        def sort_key(item: Dict[str, Any]):
            ttc_val = item["ttc_s"]
            valid_ttc = ttc_val if (ttc_val is not None and ttc_val > 0) else float("inf")
            dist_val = item["distance_m"] if item["distance_m"] is not None else float("inf")
            return (-int(item["risk_level"]), valid_ttc, dist_val)

        top_hazard = min(candidates, key=sort_key)

        return self._build_output(
            feedback_id=feedback_id,
            timestamp_sec=timestamp_sec,
            risk_level=top_hazard["risk_level"],
            hazard_type=top_hazard["hazard_type"],
        )

    def _build_output(
        self,
        feedback_id: str,
        timestamp_sec: float,
        risk_level: RiskLevel,
        hazard_type: str,
    ) -> Dict[str, Any]:
        """최종 출력 JSON 딕셔너리 포맷팅"""
        is_critical = risk_level == RiskLevel.CRITICAL
        vib_enabled = risk_level > RiskLevel.SAFE

        return {
            "feedback_id": feedback_id,
            "timestamp": timestamp_sec,
            "risk_level": risk_level.name,
            "hazard_type": hazard_type,
            "interrupt_current": is_critical,
            "vibration": {
                "enabled": vib_enabled,
                "pattern_id": int(risk_level),  # SAFE: 0, WARNING: 1, CRITICAL: 2
            },
        }


# --- 실행 예시 ---
if __name__ == "__main__":
    sample_ipc = {
        "frames": [
            {"frame_index": 0, "timestamp": 1791124510.0, "detections": []},
            {"frame_index": 1, "timestamp": 1791124510.5, "detections": []},
            {"frame_index": 2, "timestamp": 1791124511.0, "detections": []},
        ],
        "image_width": 640,
        "image_height": 480,
        "success": True,
        "tracks": [
            {
                "track_id": 1,
                "class_name": "person",
                "confidence": 0.88,
                "distance_m": 1.92,
                "bearing_deg": -1.25,
                "ttc_s": 1.42,
                "closing_speed_mps": 1.35,
                "path": "in_path",
                "reliable": True,
            },
            {
                "track_id": 2,
                "class_name": "bicycle",
                "confidence": 0.91,
                "distance_m": 6.5,
                "bearing_deg": 2.1,
                "ttc_s": 1.85,
                "closing_speed_mps": 3.51,
                "path": "in_path",
                "reliable": True,
            },
        ],
    }

    evaluator = HazardEvaluator()
    result = evaluator.evaluate(sample_ipc)

    import json
    print(json.dumps(result, indent=2, ensure_ascii=False))