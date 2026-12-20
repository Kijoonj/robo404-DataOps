# ROBO404 DataOps · 개발 명세 4판 · Spark

**주행 중에 급제동을 감지하고, 종료 후 원본으로 검증해 다음 실험을 정한다.** CARLA 또는 Mock Producer에서 발생한 메시지를 Kafka로 전달한다. 네 파트 모두 Spark Structured Streaming과 PySpark 배치를 사용한다. 원본 저장과 실시간 처리는 병렬이다. 파일은 재현 실험과 마감 검증에 사용한다.

[Spark 공통 실행 규격](docs/SPARK.md) · [공통 구현 규격](docs/IMPLEMENTATION.md) · [7개 토픽과 데이터 계약](contracts/stream/README.md) · [최종 파일 계약](contracts/README.md) · [발표 리허설](docs/DEMO.md)

## 담당과 시작점

아래 표에서 본인 파트의 `SPEC.md`를 열고 담당 모듈을 구현한다. 다른 파트가 준비되기 전에는 표의 독립 입력으로 테스트한다.

| 담당 | 주행 중 | 종료 후 | 독립 입력 |
|---|---|---|---|
| [CARLA 담당](simulation/SPEC.md) | tick 발행, 비동기 RGB 업로드 | 종료 통지와 새 설정 재실행 | python -m mock_producer |
| [1 · 수집·저장](ingestion/SPEC.md) | Kafka·MinIO·Prometheus 구성, Spark 원본 보존 | 해시 검증과 원본 마감 | baseline.jsonl |
| [2 · 실시간 변환](processing/SPEC.md) | Spark 프레임 정렬, 센서 조인, 가속도·5초 창 | 품질 대조와 Parquet | baseline.jsonl, candidate.jsonl |
| [3 · 분석·시각화](analytics/SPEC.md) | Spark 급제동 탐지, PostgreSQL·Grafana | 사건 확정과 정정 | baseline-features.jsonl, events.jsonl |
| [4 · Flywheel](flywheel/SPEC.md) | Spark로 상태·지연 추적 | 검증 조율, 설정 제안과 Spark SQL 회귀 평가 | events.jsonl, 기존 gold 예제 |

[스트림 예제](fixtures/stream/v2/)는 고정 ID와 시각을 써서 단계별 결과를 비교한다. [기존 파일 예제](fixtures/v1/)와 [확장 예제](fixtures/extensions/v1/)는 최종 계산의 정답이다. 합성 RGB는 1×1 테스트 이미지다. 실제 측정과 구별한다.

**구현 상태**는 오프라인 Mock과 합성 입력, 토픽별 스키마, 미리보기·계약 테스트, Spark 공통 Kafka 쿼리 생성 함수까지다. Kafka 발행 어댑터, Compose 인프라, CARLA 실행, Spark 상시 서비스, Prometheus·Grafana 및 업무별 배치 처리 함수는 각 파트의 구현 대상이다.

## 테스트용 Mock 입력

Python 3.9 이상에서 프로젝트 루트를 열고 실행한다. 환경에 따라 python을 python3 또는 py로 바꾼다.

```bash
python -m mock_producer --rate 20
python -m mock_producer --scenario candidate --speed 10
python -m mock_producer --fault reorder --fast
python -m mock_producer --fault delay-rgb --fast
```

표준 출력에 한 줄씩 Kafka의 topic, key, value를 재현한다. 기본 합성 주행은 시작 1건, 차량 상태 21건, 이미지 참조 5건, 종료 1건이다. 정상 입력은 10Hz 시뮬레이션을 재현하며 --rate는 벽시계 발행 속도만 바꾼다. --speed는 추가 배속, --fast는 대기 생략이다. --fault는 duplicate, drop, reorder, late, delay-rgb, failed 중 하나다. 기본값은 none이다.

매 실행마다 새 run_id를 발급한다. 동일 ID 재전송은 저장한 JSONL을 그대로 재생한다. 변경 주행의 기본 request_id는 과거 예제 값이다. 새 실험과 연결할 때는 --scenario candidate --request-id 뒤에 실제 요청 UUID를 지정한다. 이 Mock은 미리 만든 주행을 재생하며 임의의 설정에서 새로운 물리 결과를 계산하지 않는다.

## 테스트

```bash
python -m pip install -r requirements-contracts.txt
python -m unittest discover -v
python -m tools.prepare --root work/inputs
```

`tools.prepare`는 파일 검증용 입력을 한 번 복사하고 기존 경로를 덮어쓰지 않는다. 실시간 통합 시연은 비어 있는 새 작업 루트에서 시작한다. 팀원 1~4는 구현 후 `python -m tools.acceptance processing`처럼 모듈명을 지정해 파일 결과도 검증한다. 미구현 함수는 Pending implementation으로 끝난다.

각 담당자는 자기 모듈의 SPEC.md와 테스트를 기준으로 작업한다. 스키마를 변경할 때는 생산자와 소비자가 함께 예제·테스트를 갱신한다. 실측 원본, 비밀값, 로컬 실행 데이터는 커밋하지 않는다.
