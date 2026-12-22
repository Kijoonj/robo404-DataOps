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

## 아직 구현하지 않은 것

- `python -m ingestion serve`: Spark archive 쿼리, MinIO 원본 보존, 격리와 품질 경고
- 종료 후 offset 대조, 스트림 원본의 raw 복원, archive/R/status.json, `stream-test`
- 처리량·지연·lag 등 1번의 Prometheus 지표
