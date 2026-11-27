GitHub 저장소에 바로 복사해 붙여넣을 수 있도록 마크다운(`README.md`) 형식으로 작성했습니다. 프로젝트 성격에 맞게 저장소 이름과 실행 환경 안내 부분만 가볍게 수정해 사용하시면 됩니다.

```markdown
# Visual Assistance Decision & Guidance Engine

시각장애인 보행 보조 시스템을 위한 **통합 위험도 판단 및 멀티모달 피드백(TTS · 진동) 제어 엔진**입니다.  
카메라 기반 객체 추적(YOLO), 실시간 경로 안내(RabbitMQ STOMP), 목적지 후보 검색(HTTPS) 데이터를 통합 분석하여 우선순위에 따라 음성 안내(Edge-TTS)와 웨어러블 진동 모듈(ESP32-C6 MQTT)을 제어합니다.

---

## 주요 기능

1. **실시간 보행 위험도 평가 (`hazard_evaluator.py`)**
   - 사람 평균 보행 속도(`4 km/h ≈ 1.11 m/s`)를 기준으로 접근 객체와 정지 객체를 구분합니다.
   - 다중 위험 발생 시 **위험 등급(`CRITICAL > WARNING > SAFE`) → 충돌 예상 시간(`ttc_s`) → 거리(`distance_m`)** 순으로 최우선 위험을 선정합니다.
   - 방위각(`bearing_deg`)을 분석해 `좌측 / 전방 / 우측` 방향별 한국어 경고 문장을 자동 생성합니다.
2. **우선순위 기반 TTS 음성 출력 및 끼어들기 제어 (`tts.py`)**
   - **`CRITICAL` 발생 시**: 재생 중인 경로 안내 음성을 즉시 중단하고 보류(Pending)한 뒤 긴급 경고를 우선 출력하며, 위험 해소 후 중단된 경로 안내를 자동 재개합니다.
   - **`WARNING` 발생 시**: 현재 다른 음성 안내가 출력되지 않는 유휴 타이밍에만 동일 객체당 1회 안내합니다.
   - **크로스 플랫폼 오디오 지원**: macOS(`afplay`), Android Termux(`play-audio`), Linux(`mpg123`) 환경을 자동 감지하여 재생합니다.
3. **ESP32-C6 진동 피드백 및 ACK 상태 관리 (`comm_clients.py`)**
   - MQTT(`QoS 1`, `retain=false`)를 통해 진동 세기(`0: 정지`, `1: 약`, `2: 강`)를 전송하고 디바이스 ACK를 추적합니다.
   - 상태 전이 시점에만 명령을 발행하며, 발행 후 1초 이내 ACK 미수신 시 미확인(Unconfirmed)으로 기록해 다음 평가 주기에 재발행합니다.
4. **외부 내비게이션 및 목적지 검색 연동 (`comm_clients.py`)**
   - **경로 안내**: RabbitMQ STOMP(`/topic/location`) 구독을 통한 실시간 턴바이턴(Turn-by-Turn) 음성 안내
   - **목적지 검색**: `GET /destination/search` 요청을 통한 상위 5개 목적지 후보 음성 브리핑

---

## 프로젝트 구조

```text
├── config.py              # 브로커 접속 정보, MQTT 토픽, 위험도 판단 임계값 설정
├── hazard_evaluator.py    # 순수 YOLO 위험도 평가 알고리즘 및 경고 문구 생성
├── comm_clients.py        # MQTT(ESP32 진동/ACK), STOMP(경로 안내), HTTPS(목적지 검색) 클라이언트
├── tts.py                 # 우선순위 큐 및 인터럽트 복귀를 지원하는 비동기 TTS 워커
└── decision_engine.py     # 입력 데이터 통합 및 피드백 분배 메인 컨트롤러

```

---

## 위험도 분류 기준

| 위험 등급 | 대상 객체 (`class_name`) | 판단 조건 | 진동 레벨 | TTS 동작 방식 |
| --- | --- | --- | --- | --- |
| **CRITICAL** | `bicycle`, `car`, `motorcycle`, `bus`, `truck` | 거리 `10m` 이내 & 접근 속도 `> 1.11 m/s` | `2` (강) | 기존 안내 즉시 중단 후 긴급 출력 (종료 후 재개) |
| **WARNING** | `bicycle`, `car`, `motorcycle`, `bus`, `truck` | 거리 `10m` 이내 & 정지 상태 (`≤ 1.11 m/s`) | `1` (약) | 유휴 타이밍에 객체당 1회 출력 |
| **WARNING** | `person` | 거리 `5m` 이내 & 접근 속도 `> 1.11 m/s` 또는 3명 이상 밀집 | `1` (약) | 유휴 타이밍에 1회 출력 |
| **WARNING** | `fire hydrant`, `stop sign`, `dog` | 거리 `3m` 이내 | `1` (약) | 유휴 타이밍에 객체당 1회 출력 |
| **SAFE** | 해당 없음 | 전방 유효 위험 요소 없음 | `0` (정지) | 위험 상태에서 `SAFE` 전환 시 1회 정지 명령 발행 |

> **전처리 필터**: `reliable == False` 이거나 이동 경로(`path`)가 `"leaving"` 또는 `"clear"`인 객체는 평가에서 제외됩니다.

---

## 설치 및 실행 방법

### 1. 필수 패키지 설치

```bash
pip install edge-tts stomp.py paho-mqtt aiohttp

```

*(Linux / Android Termux 환경에서는 시스템 오디오 플레이어 설치가 필요합니다.)*

```bash
# Ubuntu / Debian
sudo apt-get install mpg123

# Android (Termux)
pkg install play-audio

```

### 2. 환경 설정 (`config.py`)

실행 전 `config.py`에서 브로커 및 API 서버 주소를 환경에 맞게 수정합니다.

* `STOMP_HOST`, `STOMP_PORT`, `STOMP_USER`, `STOMP_PASS`
* `MQTT_HOST`, `MQTT_PORT`, `MQTT_CMD_TOPIC`, `MQTT_ACK_TOPIC`
* `DESTINATION_API_BASE_URL`

### 3. 코드 연동 예시 (`main.py`)

```python
import asyncio
from decision_engine import DecisionEngine

async def main():
    engine = DecisionEngine()
    engine.start()  # TTS 워커, MQTT, STOMP 백그라운드 시작

    try:
        # 1) 목적지 후보 검색 및 음성 안내
        await engine.search_and_announce_destinations("삼성역")

        # 2) YOLO 트래킹 루프에서 매 프레임 호출
        while True:
            # tracking_data = get_latest_yolo_tracks()
            # result = engine.evaluate_yolo(tracking_data)
            await asyncio.sleep(0.05)
    finally:
        await engine.stop()

if __name__ == "__main__":
    asyncio.run(main())

```

---

## 입출력 데이터 명세

### 1. YOLO 추적 입력 (`evaluate_yolo` 인자)

```json
{
  "success": true,
  "frames": [
    {
      "frame_index": 2,
      "timestamp": 1791124511.0
    }
  ],
  "tracks": [
    {
      "track_id": 1,
      "class_name": "motorcycle",
      "distance_m": 6.5,
      "closing_speed_mps": 3.51,
      "bearing_deg": 15.2,
      "ttc_s": 1.85,
      "path": "in_path",
      "reliable": true
    }
  ]
}

```

### 2. ESP32-C6 MQTT 진동 명령 & ACK

* **Command Publish (`wasd/v2/glasses-01/commands/vibration`, QoS 1)**
```json
{
  "request_id": "fb_20261128_0001",
  "level": 2
}

```


* **ACK Subscribe (`wasd/v2/glasses-01/events/vibration`, QoS 1)**
```json
{
  "request_id": "fb_20261128_0001",
  "status": "applied",
  "duplicate": false
}

```



```

```
