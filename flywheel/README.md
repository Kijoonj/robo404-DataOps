# 4번 · 주행 마감, 재실험 제안과 비교

명세는 [SPEC.md](SPEC.md)다. 모든 명령은 저장소 루트에서 실행한다. 공용 환경과 환경변수는 [1번 안내](../ingestion/README.md)를 따른다.

```bash
source .venv/bin/activate
python -m pip install -r flywheel/requirements.txt
set -a; source .env; set +a
export PYSPARK_SUBMIT_ARGS="--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7 pyspark-shell"
python -m flywheel serve --root work/demo
```

1·2·3번 서비스와 같은 --root를 쓴다. 2번의 `processing run`과 3번의 `analytics run`, `analytics retract`를 직접 호출하므로
세 파트의 코드가 한 폴더에 있어야 한다.

## 시연 순서

```bash
python -m mock_producer --rate 2 | python -m ingestion.send
ls work/demo/requests
python -m mock_producer --scenario candidate --request-id REQUEST_ID --rate 2 | python -m ingestion.send
```

기준 주행이 끝나면 요청이 자동으로 생긴다. 그 폴더 이름을 REQUEST_ID에 넣어 후보 주행을 보낸다.
Mock 후보는 제동 거리가 4m로 고정된 예제다. 다른 거리의 요청은 `simulation replay`가 필요하다.

- 비교 보고서: `comparisons/Q/C/report.html`
- 반복 실험 요약: `reports/regression.html`, 같은 내용의 데이터는 regression.json
- 주행별 진행 상태: `finalization/R/state.json`, 실시간 경보와 확정 결과의 차이는 live.json
- Grafana 실시간 주행 화면의 "제동 거리 실험" 표
- 지표: localhost:9104/metrics. FLYWHEEL_METRICS_PORT로 바꾼다.

## 수동 명령

```bash
python -m flywheel finalize --root ROOT --run-id R
python -m flywheel propose --root ROOT --run-id R
python -m flywheel compare --root ROOT --request-id Q --candidate-id C
python -m flywheel summarize --root ROOT
```

종료 코드는 0 성공·판정 완료, 2 계약 위반, 3 품질 실패, 4 대기, 5 저장 장애다. 4와 5는 다시 실행하면 이어서 진행한다.

## 브로커 없이 확인

```bash
python -m flywheel stream-test --root work/check < fixtures/stream/v2/events.jsonl
python -m unittest flywheel.test_stage flywheel.test_finalizer -v
python -m tools.acceptance flywheel
```

## 동작 규칙

- 주행별 작업 대기열은 ROOT/state/v4/finalizer.sqlite에 있다. checkpoints/v4/finalizer와 함께 유지한다.
- 한 번에 한 주행씩, 최근 주행부터 마감한다. 대기 중인 주행은 최대 30초 간격으로 다시 확인한다.
- 계약에 맞지 않는 메시지는 처리에서 빼고 finalizer.sqlite의 rejected 표에 topic·partition·offset과 사유를 남긴다. 처리한 위치는 inputs 표에 있다.
- 다른 파트의 명령이 결과 JSON 없이 끝나면 계약 위반으로 보지 않고 다시 시도한다.
- finalized와 excluded는 바뀌지 않는다. 원본을 고쳐 다시 판정하려면 새 run_id로 주행한다.
- 품질 실패·중단·격리된 주행은 잠정 경보를 철회한다. 요청에 연결된 후보라면 ineligible 비교도 남긴다.
- 합성 데이터는 몇 번을 반복해도 hold다. review_candidate는 실제 CARLA 쌍 3개와 서로 다른 seed 3개가 필요하다.
