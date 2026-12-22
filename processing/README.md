# 2번 · 주행 특징 계산과 품질 검사

저장소 루트에서 실행한다. 입력 계약은 [SPEC.md](SPEC.md), Kafka 설정은
[공통 Spark 문서](../docs/SPARK.md)를 따른다. 미리보기는 `python -m processing`이다.

## 환경

Python 3.11 또는 3.12와 Java 17을 사용한다. 기존 가상환경이 있으면 생성 단계는 생략한다.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r processing/requirements.txt
export PYSPARK_PYTHON="$VIRTUAL_ENV/bin/python"
```

Java 17 설치 폴더를 JAVA_HOME으로 설정한다. 이 작업용 Mac에서는 가상환경에
jdk4py 17을 설치했으므로 활성화 후 아래 명령으로 지정할 수 있다.

```bash
export JAVA_HOME="$(python -c 'import jdk4py; print(jdk4py.JAVA_HOME)')"
export SPARK_LOCAL_IP=127.0.0.1
```

## 배치

```bash
python -m tools.prepare --root work/example-input
python -m processing run --root work/example-input --run-id 11111111-1111-4111-8111-111111111111 --out work/example-output
python -m tools.acceptance processing
python -m unittest discover -v
```

prepare는 기존 경로를 덮어쓰지 않는다. 샘플에 정답도 들어 있으므로 결과는 별도 경로에서 확인한다.
통합 때에는 1번이 공개한 `raw/<run_id>/_SUCCESS`를 확인한 뒤 4번이 run을 호출한다.
--out을 생략하면 --root에 쓴다. 마지막 stdout 줄은 stage, status, path, reason이 있는 JSON이다.

| 종료 코드 | 의미 |
|---|---|
| 0 | pass. silver/<run_id>에 frames.jsonl, features.jsonl, frames.parquet 디렉터리, quality.json |
| 2 | 잘못된 주행 ID 또는 메타데이터 |
| 3 | fail. quality.json만 공개하고 3번 확정 분석을 중단 |
| 4 | 원본 마감 대기 |
| 5 | 파일 입출력 오류 |

재실행하면 원본에서 다시 계산하고 동일한 출력은 기존 디렉터리를 재사용한다.
결과가 달라지면 macOS와 Linux에서 디렉터리 교환으로 교체한다. 파일시스템이 교환을 지원해야 한다.
Spark 테스트는 PySpark가 설치된 환경에서 실행된다. 계약 의존성만 설치한 CI에서는 건너뛴다.

## 브로커 없이 확인

```bash
python -m mock_producer --rate 2 | python -m processing stream-test --root work/local
python -m mock_producer --fault delay-rgb --fast | python -m processing stream-test --root work/local
```

표준 출력은 topic, key, value를 갖는 JSONL이다. 같은 주행을 처음부터 다시 시험하려면 새 root를 쓴다.
입력 종료만으로 주행을 닫지 않는다. 테스트는 별도 stream-test.sqlite를 쓰며 실제 통합 root와 분리한다.

105번에서 브레이크 명령이 시작된다. 106번에서 속력이 4에서 3.6m/s로 바뀌므로
가속도는 −4m/s²이다. 정상 입력에서 원본 110번까지 오면 108번 특징을 내보낼 수 있다.
3번은 새 프레임만 사건 탐지에 쓰고 사진 변경은 같은 프레임의 더 높은 revision으로 반영한다.

## Kafka 서비스

입력 carla.run.lifecycle, carla.telemetry, carla.sensor.metadata와 출력 driving.features,
data.quality.events 토픽을 먼저 준비한다. 단일 드라이버가 쓰기 가능한 공용 WORK_ROOT를 사용한다.

```bash
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export PYSPARK_SUBMIT_ARGS="--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7 pyspark-shell"
python -m processing serve --root work/demo
```

Prometheus 수집 주소는 기본 localhost:9102/metrics다. PROCESSING_METRICS_PORT로 변경한다.
재시작할 때 같은 root의 checkpoints/v4/features와 state/v4/features.sqlite를 함께 유지한다.
전송 직후 장애가 나면 같은 메시지를 다시 보낼 수 있다. 소비자는 주행·차량·프레임·revision으로 중복을 제거한다.
입력 오류 격리 기록은 SQLite quarantine에 있다. 활성 주행의 중복 판정 이력은 seen 테이블에서
키로 조회한다. 기존 runs.state에 있던 이력은 다음 처리 시 같은 트랜잭션에서 옮긴다.
주행이 완료되거나 실패하면 해당 seen 행을 삭제한다. 입력 좌표와 체크포인트는 계속 보존한다.

`live/<run_id>/features.done`은 구독한 고유 건수 대조와 출력 전송 확인 뒤 생성한다.
발행 건수 자체가 계획보다 적으면 실시간 전송이 끝나도 배치 품질은 실패할 수 있다.
최종 품질 판정은 quality.json을 확인한다. 시험 범위와 측정값은 [PLAN.md](PLAN.md)에 기록한다.

## 로컬 성능 시험

전용 로컬 브로커에서만 실행한다. 합성 주행은 20Hz로 일정 속력의 telemetry를 전송하고
5프레임마다 사진 참조를 보낸다. 실제 PNG를 업로드하지 않으므로 1번의 원본 검증에는 쓰지 않는다.
측정 전에 위 5개 토픽과 2번 서비스를 실행하고, 같은 가상환경을 활성화한 별도 터미널에서
서비스의 Python PID와 자식 Spark JVM PID를 확인한다. 아래 예시의 두 PID를 바꿔 사용한다.

```bash
ps -axo pid,ppid,rss,comm
python -m processing.benchmark --port 19092 --root work/demo --pid 1234 --jvm 1235 --seconds 600 --out work/probe.json
```

- 서비스와 시험기의 브로커 포트와 root를 일치시킨다. 새 실행마다 새 run ID를 사용한다.
- 표준 출력은 분 단위로 구간 시작 초, 프레임 수, 생성 지연과 수신 지연의 [p50, p95, p99]를 ms 단위로 표시한다.
- 두 지연은 같은 호스트에서 원본 전송 호출 직전부터 각각 특징 produced_at, 별도 Kafka 소비자의 수신까지 측정한다.
  DB 반영 시간과 Grafana 화면 갱신은 포함하지 않는다.
- JSON의 latency_ms는 프레임별 [생성, 수신]이다. samples에는 5초마다 경과 초, 두 프로세스의 RSS(KiB),
  SQLite runs.state 길이와 누적 수신 수를 기록한다. 상태 길이는 별도 중복 판정 테이블과 체크포인트 크기를 제외한다.
- 누락·중복·경고·예상 밖 revision 또는 마감 표식 부재를 확인하면 보고서를 저장한 뒤 종료 코드 1을 반환한다.
