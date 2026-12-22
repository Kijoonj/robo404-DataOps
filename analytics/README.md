# 3번 · 급제동 경보와 확정 분석

명세는 [SPEC.md](SPEC.md)다. 모든 명령은 저장소 루트에서 실행한다. 공용 환경과 환경변수는 [1번 안내](../ingestion/README.md)를 따른다.

```bash
source .venv/bin/activate
python -m pip install -r analytics/requirements.txt
set -a; source .env; set +a
export PYSPARK_SUBMIT_ARGS="--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7 pyspark-shell"
python -m analytics serve --root work/demo
```

1·2번 서비스와 같은 --root를 쓴다. `python -m mock_producer --rate 2 | python -m ingestion.send`로 합성 주행을 보낸다.

- 실시간 화면: localhost:3000/d/robo404-live. 주행 선택의 "최근 주행"은 새 주행을 자동으로 따라간다.
- 운영 화면: localhost:3000/d/robo404-ops. 지표는 localhost:9103/metrics이고 ANALYTICS_METRICS_PORT로 바꾼다.
- 계정은 .env의 GRAFANA_USER, GRAFANA_PASSWORD다. 대시보드는 `grafana/dashboards/json`을 고친다. 화면에서 저장할 수 없다.

## 종료 후 확정

4번이 호출하는 명령이다. 2번의 `processing run`이 끝난 뒤 실행한다.

```bash
python -m analytics run --root work/demo --run-id RUN_ID
python -m analytics retract --root work/demo --run-id RUN_ID
```

| 종료 코드 | 의미 |
|---|---|
| 0 | run은 gold/R 공개와 사건 확정, retract는 잠정 경보 철회 |
| 2 | 잘못된 ID·레코드 또는 invalid_join |
| 3 | quality_failed. gold를 만들지 않는다. 이어서 retract를 호출한다 |
| 4 | quality.json 또는 live/R/events.done 대기 |
| 5 | 파일, Kafka, PostgreSQL 장애. 다시 실행해도 안전하다 |

gold/R에는 events.jsonl, evidence.jsonl, profile.json, metrics.json, report.html이 있다.
report.html은 raw/R의 사진을 상대 경로로 읽으므로 두 폴더의 위치를 함께 유지한다.

## 브로커 없이 확인

```bash
python -m analytics stream-test --root work/check < fixtures/stream/v2/baseline-features.jsonl
python -m unittest analytics.test_live analytics.test_stage -v
python -m tools.acceptance analytics
```

## 동작 규칙

- 경보 상태는 ROOT/state/v4/events.sqlite에 있다. 재시작할 때 checkpoints/v4/events, serving과 함께 유지한다.
- 사건 탐지와 DB 저장은 별도 쿼리다. DB가 멈추면 저장 쿼리만 5초마다 다시 시작하고 탐지는 계속한다.
- features.done이 생기면 driving.features의 끝 offset까지 읽고 열린 사건을 닫은 뒤 live/R/events.done을 쓴다.
- failed를 받은 주행은 바로 철회한다. 확정·철회한 주행에는 새 잠정 경보를 만들지 않는다.
- 확정과 철회는 모두 revision 2라서 한 번 정한 결과를 다른 상태로 바꾸지 않는다.
- 사진 링크는 7일 뒤 만료되는 읽기 전용 주소다. S3_ENDPOINT_URL이 없으면 링크를 만들지 않는다.
- sensor.events(충돌·차선 침범)는 구독만 하고 아직 화면에 표시하지 않는다.
