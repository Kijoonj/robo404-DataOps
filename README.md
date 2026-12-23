# ROBO404 DataOps

CARLA 자율주행 시뮬레이션에서 차량·센서 데이터를 수집하고, 주행 중 급제동을 탐지하며, 주행 종료 후 원본을 재검증해 다음 실험을 제안하는 데이터 엔지니어링 프로젝트입니다.

## Architecture

```text
CARLA / Synthetic Runner
  ├── Driving Agent (제동 명령)
  └── Data Collector (상태, 명령, RGB)
           │
           ├── PNG ──────────────────────→ MinIO
           └── JSON → Kafka
                       ├── Spark archive → MinIO + Raw
                       └── Spark features → Kafka driving.features
                                             → Spark events → Kafka driving.events
                                             → Spark serving → PostgreSQL → Grafana
           주행 종료 → Flywheel finalizer
                       → PySpark 검증 / Silver Parquet
                       → Gold 사건 분석 및 보고서
                       → 제동 거리 추천 → 후보 재주행 → 비교
           Prometheus → Grafana (운영 지표)
```

| 모듈 | 기능 |
|---|---|
| [simulation](simulation/SPEC.md) | 동기 Tick, 직선 제동 Agent, Collector, RGB 업로드, 영속 전송 대기열 및 설정 재실행 |
| [ingestion](ingestion/README.md) | Kafka 원본 보존, MinIO, manifest·해시 검증, 격리 및 마감 |
| [processing](processing/README.md) | Spark 마이크로 배치, 프레임 정렬, 센서 참조 연결, 가속도·jerk·5초 창, 품질 검증과 Parquet |
| [analytics](analytics/README.md) | 급제동 경보, 이벤트 revision, PostgreSQL, Grafana, 확정 보고서 |
| [flywheel](flywheel/README.md) | 주행 마감 조율, 규칙 기반 제동 거리 추천, 실험 비교, 반복 평가 |

[Kafka 메시지 계약](contracts/stream/README.md) · [파일 계약](contracts/README.md) · [Spark 규격](docs/SPARK.md)

## 1. 준비

Python 3.11~3.12, Java 17, Docker Compose v2가 필요합니다. 실제 CARLA 주행은 추가로 CARLA 0.9.16 서버와 동일 버전 Python API가 필요합니다.

```bash
git clone https://github.com/Kijoonj/robo404-DataOps.git
cd robo404-DataOps
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
export PYSPARK_PYTHON="$VIRTUAL_ENV/bin/python"
export SPARK_LOCAL_IP=127.0.0.1
# JAVA_HOME은 Java 17 설치 경로로 설정
```

## 2. 가장 간단한 End-to-End 실험

Docker와 CARLA 서버 없이 합성 모델에서 새 기준 주행을 생성하고 1~4번 파트의 실제 배치 함수를 실행합니다. Spark와 Java는 필요합니다.

```bash
python -m tools.demo --root work/offline
```

기준 주행은 정지선까지 4m, 초기 속력 4m/s, 제동 시작 거리 2m로 실행합니다. 급제동을 검출하면 규칙이 목표 감속 2m/s²로 필요한 거리를 계산합니다. 후보는 동일 설정에서 제동 시작 거리만 4m로 바꾸어 실행합니다. 최종 출력의 UUID로 결과 파일을 찾을 수 있습니다.

- `work/offline/raw/<run_id>` — 원본 및 manifest
- `work/offline/silver/<run_id>` — 검증된 JSONL 및 Parquet, 품질 검사
- `work/offline/gold/<run_id>/report.html` — 급제동 분석
- `work/offline/requests/<request_id>/proposal.json` — 개선 제안
- `work/offline/comparisons/<request_id>/<candidate_id>/report.html` — 전후 비교
- `work/offline/reports/regression.html` — 반복 평가

합성 직선 주행의 기대 결과는 급제동 1→0건, 최대 감속 4→2m/s², 정지 오차 0m 유지입니다. 실제 CARLA 물리 모델의 결과는 별도 검증 대상이며 합성 결과만으로 설정을 최종 채택하지 않습니다.

## 3. 실시간 Kafka 파이프라인

```bash
cp .env.example .env
docker compose up -d
docker compose ps -a
```

Kafka, PostgreSQL, Grafana, Prometheus 및 MinIO가 준비되고 초기화 컨테이너가 종료 코드 0인지 확인합니다. 모든 Python 서비스 시작 전에 각 터미널에서 다음 환경 설정을 실행합니다.

```bash
source .venv/bin/activate
set -a; source .env; set +a
export PYSPARK_PYTHON="$VIRTUAL_ENV/bin/python"
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_SUBMIT_ARGS="--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7 pyspark-shell"
```

아래 네 명령은 각각 별도 터미널에서 실행합니다. 동일한 작업 루트를 사용합니다.

```bash
python -m ingestion serve --root work/demo
python -m processing serve --root work/demo
python -m analytics serve --root work/demo
python -m flywheel serve --root work/demo
```

서비스가 시작되면 다섯 번째 터미널에서 동일한 환경을 설정하고 주행 데이터를 발행합니다.

```bash
python -m simulation stream --config fixtures/v1/baseline/raw/metadata.json --root work/demo --rate 2
```

`--rate 2`는 실제 발행 속도를 늦춰 경보 변화를 관찰하기 위한 옵션입니다. 시뮬레이션 시간 기준 차량 상태와 제어 명령은 10 Hz, RGB 참조는 2 Hz입니다. 합성 이미지는 1×1 테스트 PNG입니다.

Flywheel이 기준 주행을 마감하고 `work/demo/requests/<request_id>`에 요청을 만들면 해당 ID로 재주행합니다.

```bash
python -m simulation replay --root work/demo --request-id REQUEST_ID --publish --rate 2
```

후보 주행 마감 후 `comparisons`와 `reports` 아래 결과를 확인합니다. 후보 재실행은 명시적으로 요청하는 방식입니다.

| 서비스 | 접속 |
|---|---|
| Grafana 주행 | http://localhost:3000/d/robo404-live |
| Grafana 운영 | http://localhost:3000/d/robo404-ops |
| Prometheus | http://localhost:9090 |
| MinIO 콘솔 | http://localhost:9001 |

로그인 정보는 로컬 `.env`를 확인합니다. 서비스를 종료한 뒤 `docker compose down`을 실행하면 볼륨은 유지됩니다. 재시작 시 Kafka 체크포인트와 SQLite 상태를 함께 유지합니다. 새 실험 환경은 별도 작업 루트와 격리된 브로커로 시작합니다.

## 4. 자율주행 로직과 CARLA

### 영상 기반 제동 판단

발표에 사용한 CARLA 공식 녹화 영상에서 YOLOX 차량 검출 결과와 화면 중앙 기준을 이용해 제동 요청을 계산합니다.

```bash
python -m pip install -r simulation/vision/requirements.txt
sh simulation/vision/fetch.sh
python -m simulation.vision.vision_brake --out work/vision --video
```

`decisions.csv`, 표시 영상 `analysis.mp4`, 주요 프레임 이미지가 생성됩니다. 해당 예제는 녹화 영상 판단 실험이며 차량 물리 제어는 아래 직선 정지 Agent가 담당합니다.

### 실시간 CARLA 직선 정지 실험

실제 CARLA 서버를 띄우고 호환 Python API를 설치합니다. `fixtures/v1/baseline/raw/metadata.json`을 `work/carla.json`에 복사한 뒤 source를 carla로 지정하고, 맵의 실제 도로에서 확인한 spawn 좌표와 yaw, 차량 blueprint를 입력합니다. 예제의 0 좌표는 실행할 수 없습니다. Runner만 월드 Tick을 관리해야 합니다.

```bash
python -m simulation stream --config work/carla.json --root work/demo --host 127.0.0.1 --port 2000
```

StopAgent는 남은 거리와 시작 거리 설정으로 제동 명령을 계산합니다. Collector는 프레임별 차량 상태, 명령, RGB를 별도 기록합니다. 서버 버전과 Git commit, run_id, seed 등이 metadata에 담깁니다. 실제 CARLA 환경은 GPU 서버에서 검증해야 합니다.

## 5. 테스트

```bash
python -m unittest discover -v
python -m tools.acceptance ingestion
python -m tools.acceptance processing
python -m tools.acceptance analytics
python -m tools.acceptance flywheel
```

각 파트별 상세 명령과 장애 대응은 위 모듈 링크를 참고합니다. 코드·계약·테스트는 Git으로 관리하며 비밀값, 원본 주행 데이터 및 모델 다운로드 파일은 커밋하지 않습니다.

## 통합 검증 기록

2026-12-23 로컬 macOS에서 팀 브랜치 통합 후 다음을 확인했습니다.

- 전체 unittest 135개 통과, 네 파트 synthetic acceptance 통과
- `tools.demo`로 새 기준·후보 주행 생성 및 비교 성공
- Docker Compose 실시간 경로에서 기준·후보 각각 21개 프레임 DB 저장 및 마감 완료
- 실시간 비교 결과 improved, 급제동 변화 -1건, 최대 감속 변화 -2m/s², 절대 정지 오차 변화 0m
- Grafana health 정상, 공식 녹화 영상 120프레임 중 제동 요청 22프레임 재현

CARLA 서버를 사용하는 물리 주행은 이번 통합 검증에서 실행하지 않았습니다.
