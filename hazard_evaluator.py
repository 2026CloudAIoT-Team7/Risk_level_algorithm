# 순수 YOLO 위험도 판단 및 경고 문장 생성

from datetime import datetime
from enum import IntEnum
from typing import Any, Dict, List, Optional

from config import KST, HazardConfig


class RiskLevel(IntEnum):
    SAFE = 0
    WARNING = 1
    CRITICAL = 2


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


class HazardEvaluator:
    """통신과 분리된 순수 YOLO 위험도 평가 및 경고 문구 생성 모듈"""

    VEHICLE_CLASSES = {"car", "motorcycle", "bus", "truck"}
    BICYCLE_CLASSES = {"bicycle"}
    STATIC_OBSTACLE_CLASSES = {"fire hydrant", "stop sign"}
    ANIMAL_CLASSES = {"dog"}

    def __init__(self, config: Optional[HazardConfig] = None):
        self.config = config or HazardConfig()
        self._current_date_str: str = ""
        self._seq_counter: int = 0

    def generate_request_id(self, timestamp_sec: float) -> str:
        """fb_YYYYMMDD_XXXX 형식의 고유 ID 생성 (KST 기준 자정 초기화)"""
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

    def build_tts_sentence(self, hazard: Dict[str, Any]) -> str:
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

    def evaluate(self, tracking_data: Dict[str, Any]) -> Dict[str, Any]:
        """추적 데이터를 분석해 최우선 위험 객체 및 판단 결과를 반환"""
        frames = tracking_data.get("frames", [])
        timestamp_sec = (
            float(frames[-1].get("timestamp", datetime.now(tz=KST).timestamp()))
            if frames else float(datetime.now(tz=KST).timestamp())
        )
        request_id = self.generate_request_id(timestamp_sec)

        tracks = tracking_data.get("tracks", []) if tracking_data.get("success", False) else []
        valid_tracks = [
            t for t in tracks
            if t.get("reliable", False) and t.get("path") not in self.config.ignored_paths
        ]
        active_track_ids = {t.get("track_id") for t in valid_tracks}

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

        # 보행자 밀집 (3명 이상)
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

        if not candidates:
            return {
                "request_id": request_id,
                "timestamp": timestamp_sec,
                "risk_level": RiskLevel.SAFE,
                "hazard_type": "PATH_CLEAR",
                "top_hazard": None,
                "tts_sentence": None,
                "active_track_ids": active_track_ids,
            }

        # 우선순위 정렬: CRITICAL > WARNING > SAFE -> ttc_s 짧은 순 -> distance_m 가까운 순
        def sort_key(item: Dict[str, Any]):
            ttc_val = item["ttc_s"]
            valid_ttc = ttc_val if (ttc_val is not None and ttc_val > 0) else float("inf")
            dist_val = item["distance_m"] if item["distance_m"] is not None else float("inf")
            return (-int(item["risk_level"]), valid_ttc, dist_val)

        top = min(candidates, key=sort_key)
        return {
            "request_id": request_id,
            "timestamp": timestamp_sec,
            "risk_level": top["risk_level"],
            "hazard_type": top["hazard_type"],
            "top_hazard": top,
            "tts_sentence": self.build_tts_sentence(top),
            "active_track_ids": active_track_ids,
        }