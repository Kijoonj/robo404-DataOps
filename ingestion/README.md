# 1번 · 공용 환경과 원본 저장

명세는 [SPEC.md](SPEC.md)다. 모든 명령은 저장소 루트에서 실행한다.

## 공용 환경

Docker Desktop을 켠 뒤 실행한다.

```bash
cp .env.example .env
docker compose up -d
docker compose ps -a
```

kafka, postgres, prometheus, grafana가 healthy, minio가 Up, kafka-init과 minio-init이 Exited (0)이면 준비된 것이다.
MinIO 이미지에는 헬스체크용 도구가 없어 minio-init의 성공으로 준비를 확인한다.
초기화 작업이 7개 토픽(파티션 3, 보관 24시간)과 `robo404` 버킷을 만든다. 자동 토픽 생성은 꺼져 있다.

| 서비스 | 호스트 주소 | 컨테이너 내부 주소 |
|---|---|---|
| Kafka | localhost:9092 | kafka:29092 |
| MinIO API / 콘솔 | localhost:9000 / localhost:9001 | minio:9000 |
| PostgreSQL | localhost:5432/robo404 | postgres:5432 |
| Prometheus | localhost:9090 | prometheus:9090 |
| Grafana | localhost:3000 | grafana:3000 |

5432를 이미 쓰는 PC에서는 .env의 POSTGRES_PORT와 DATABASE_URL 포트를 함께 바꾼다.
Python 서비스를 실행할 셸에서는 환경변수를 불러온다.

```bash
set -a; source .env; set +a
```

- **2·3·4번:** 호스트에서 뜨는 /metrics를 Prometheus가 5초마다 읽는다. 9102(2번)는 확정, 9101(1번)·9103(3번)·9104(4번)는 제안값이다.
  실행하지 않은 서비스는 down으로 보인다. 포트는 `infra/prometheus/prometheus.yml`에서 바꾼다.
- **3번:** 데이터소스 `robo404-postgres`, `robo404-prometheus`가 등록되어 있다. 대시보드 provisioning 폴더가 준비되면
  `infra/grafana/datasources`를 그 폴더로 옮기고 .env의 GRAFANA_PROVISIONING을 바꾼다. DB 테이블은 만들지 않는다.
- **CARLA 담당:** 다른 PC에서 접속하려면 서버의 .env에서 BIND_ADDRESS와 KAFKA_ADVERTISED_HOST를 바꾼다.
  Kafka에는 인증이 없으므로 신뢰하는 네트워크에서만 연다. MinIO 비밀번호도 먼저 바꾼다.

`docker compose down`은 데이터를 유지한다. `docker compose down -v`는 Kafka·MinIO·DB 데이터를 모두 지운다.

## 파일 원본 저장

```bash
python -m pip install -r requirements-contracts.txt
python -m tools.prepare --root work/inputs
python -m ingestion run --root work/inputs --run-id 11111111-1111-4111-8111-111111111111 --out work/output
python -m unittest ingestion.test_stage -v
python -m tools.acceptance ingestion
```

landing/R을 검증해 raw/R에 원본 바이트, manifest.json, _SUCCESS를 공개한다. 마지막 stdout 줄은 stage, status, path, reason이다.

| 종료 코드 | 의미 |
|---|---|
| 0 | published 또는 reused |
| 2 | 계약 위반. quarantine/R/시도UUID/error.json과 payload에 보존 |
| 4 | _READY 대기 |
| 5 | 저장 장애, 권한 오류 또는 stored_corrupt. 기존 raw는 바꾸지 않음 |

## 실시간 원본 저장

Python 3.11 또는 3.12와 Java 17이 필요하다. 공용 환경을 먼저 띄운다.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r ingestion/requirements.txt
set -a; source .env; set +a
export PYSPARK_SUBMIT_ARGS="--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7 pyspark-shell"
python -m ingestion serve --root work/demo
```

다른 터미널에서 같은 환경변수로 합성 주행을 보낸다. `ingestion.send`는 테스트용이며 PNG 예제를 MinIO에 먼저 올린다.

```bash
python -m mock_producer --rate 2 | python -m ingestion.send
python -m mock_producer --fault duplicate --rate 20 | python -m ingestion.send
```

브로커 없이 같은 처리를 확인한다. 원본은 ROOT/objects에 저장하고 품질 경고만 stdout에 출력한다.

```bash
python -m mock_producer --fast | python -m ingestion stream-test --root work/local
```

| 경로 | 내용 |
|---|---|
| MinIO archive/R/V/topic/partition/first-last.jsonl | Kafka key·value 바이트(base64), 수신 UTC, offset |
| ROOT/archive/R/status.json | 상태와 고유 수신 건수. 4번은 archived와 raw/R/_SUCCESS를 함께 확인한다 |
| ROOT/raw/R | 마감된 v1 원본, manifest.json, _SUCCESS |
| ROOT/quarantine/R/UUID | 계약 위반·충돌 메시지 원본과 사유. run을 알 수 없으면 _unattributed |
| ROOT/state/v4/archive.sqlite | 수신 이력과 미전송 대기열. ROOT/checkpoints/v4/archive와 함께 유지한다 |

| 상태 | 의미 |
|---|---|
| collecting / draining | 수신 중 / finished 이후 목표 offset·건수·이미지 확인 중 |
| incomplete | missing_started, count_mismatch, missing_object. 늦은 데이터가 오면 재개한다 |
| stalled | finished 없이 60초간 수신 없음. 새 메시지가 오면 재개한다 |
| archived | raw 공개 완료 |
| failed | 발행자가 failed를 보냄 |
| quarantined | conflict, invalid, hash_mismatch, archive_mismatch 등. 자동으로 풀리지 않는다 |

- 수신 이력을 SQLite에 커밋한 뒤 MinIO에 올린다. 업로드가 실패하면 배치를 실패시켜 Spark 체크포인트가 넘어가지 않는다.
  serve가 종료되면 같은 --root로 다시 실행한다. 미전송 항목부터 이어 간다.
- 마감 시 MinIO에서 원본 묶음을 다시 읽어 해시를 확인하고, Spark left_anti join으로 수신 이력과 offset을 양방향 대조한다.
- 같은 내용의 재전송은 raw에 남겨 2번이 중복으로 집계한다. 같은 키의 다른 내용은 conflict로 막는다.
- `docker compose down -v`로 Kafka를 비웠다면 새 --root를 쓴다. 이전 체크포인트의 offset은 맞지 않는다.

Prometheus 지표는 localhost:9101/metrics이고 INGESTION_METRICS_PORT로 바꾼다. 입력률, 처리율, 배치 시간, 파티션별 lag와 수신 수,
저장 지연, 미저장 묶음, 중복·충돌·계약 위반 수를 제공한다.
