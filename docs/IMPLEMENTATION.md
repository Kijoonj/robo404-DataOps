# 공통 구현 규격 4판 · 실시간 처리와 종료 후 검증

**첫 시연의 성공 조건은 주행이 끝나기 전에 급제동이 화면에 나타나는 것이다.** 주행 중의 수치는 잠정값이다. 종료 후 원본을 대조하고 정제·분석을 다시 실행한 결과로만 실험을 평가한다.

```text
CARLA / Mock ── telemetry · lifecycle ──────▶ Kafka
     └─ PNG → MinIO ── sensor.metadata ────▶ Kafka
                                                ├─ 1 Spark 원본 보존 → MinIO
                                                └─ 2 Spark 실시간 변환 → driving.features
                                                                     ↓
                                                        3 Spark 사건 탐지 → PostgreSQL → Grafana
종료 후 4가 PySpark 배치 조율 → 1 원본 마감 → 2 품질·정제 → 3 확정 분석 → 4 비교·재실험 → CARLA
```

## 기술 선택과 연결

- 네 파트 모두 Spark Structured Streaming과 PySpark 배치를 사용한다. Kafka KRaft, MinIO, PostgreSQL, Prometheus, Grafana, Docker Compose를 연동한다. 단일 차량과 전방 RGB로 시작한다. [Spark 공통 실행 규격](SPARK.md)을 구현 기준으로 사용한다.
- 팀원 1은 루트 compose.yaml, 환경변수 예시, Kafka 토픽·MinIO 버킷과 DB 준비를 맡는다. 로컬 기본 주소는 Kafka localhost:9092, MinIO localhost:9000, PostgreSQL localhost:5432/robo404, Prometheus localhost:9090, Grafana localhost:3000이다. 컨테이너 내부는 서비스 DNS와 Kafka 내부 listener를 사용한다. 자격 증명은 로컬 환경변수로 주입한다.
- 통합용 환경변수는 KAFKA_BOOTSTRAP_SERVERS, S3_ENDPOINT_URL, S3_BUCKET, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, DATABASE_URL, WORK_ROOT다. WORK_ROOT 기본값은 work/demo다. 오프라인 Mock은 별도 서비스와 환경변수가 필요 없다.
- [Kafka 계약](../contracts/stream/README.md)의 7개 토픽과 JSON Schema를 따른다. 개발용 단일 broker는 토픽당 3개 파티션, 복제 1, 보관 24시간부터 시작한다. 이 구성에 broker 장애 내성을 가정하지 않는다. 원본의 장기 보관은 MinIO가 맡는다.
- Spark groupIdPrefix는 G1=robo404-archive-v2, G2=robo404-features-v2, G3=robo404-events-v2, DB 저장기=robo404-serving-v2, G4=robo404-finalizer-v2다. 각 쿼리가 별도 체크포인트와 자동 생성된 group ID를 사용한다. 원본 보존 완료를 기다렸다가 실시간 계산을 시작하지 않는다.

## 실행 인터페이스와 책임

| 담당 | 주행 중 구현할 명령 | 종료 후 구현할 명령과 산출물 |
|---|---|---|
| CARLA | python -m simulation stream --config CONFIG | python -m simulation replay --root ROOT --request-id Q --out ROOT --publish. 새 run으로 재발행 |
| 1 | python -m ingestion serve --root ROOT | 원본 대조 후 raw/R, manifest, _SUCCESS 및 archive/R/status.json |
| 2 | python -m processing serve --root ROOT | python -m processing run --root ROOT --run-id R --out ROOT. silver/R와 quality.json |
| 3 | python -m analytics serve --root ROOT | python -m analytics run --root ROOT --run-id R --out ROOT. gold/R와 metrics.json |
| 4 | python -m flywheel serve --root ROOT | python -m flywheel finalize --root ROOT --run-id R. 재계산 조율과 비교·요청 |

명령의 ROOT, R, Q는 작업 루트, 주행 ID, 요청 ID로 바꾼다. 현재 코드에 있는 인자 없는 미리보기와 파일용 함수는 보존한다. 각 모듈의 serve는 신규 구현이다. 팀별로 `stream.py`에서 메시지 처리를 구현하고 CLI와 브로커 입출력 코드를 분리한다. 미리보기는 Python 3.9 이상, Spark는 Python 3.11 또는 3.12와 Java 17, requirements-spark.txt로 통일한다. 운영 의존성은 담당 모듈별 requirements.txt로 분리하고 일반 미리보기에서는 로드하지 않는다.

## 브로커 없이 팀별로 연결하는 방법

각 파트는 구현 후 `python -m 모듈명 stream-test --root ROOT`로 표준 입력의 JSONL을 한 줄씩 처리할 수 있게 한다. 이 명령은 표준 입력이 닫히기 전에도 처리 결과를 즉시 출력한다. Kafka와 동일한 변환 함수를 호출한다. 브로커 대신 topic, key, value 래퍼를 사용하고 로그는 stderr로 분리한다. 시작·종료 신호가 없는데 EOF를 정상 종료로 합성하지 않는다.

- 팀원 1은 baseline.jsonl과 candidate.jsonl을 각각 입력받아 테스트용 PNG를 해당 시나리오의 fixtures/v1 원본에서 읽고, ROOT에 원본과 마감 상태를 만든다. 실시간 MinIO 어댑터는 별도로 통합 검증한다.
- 팀원 2는 mock_producer 출력을 읽어 driving.features와 data.quality.events를 출력한다. 정상 테스트는 프레임별 최종 revision과 고정 정답을 대조한다. 최초 발행 UTC와 임의 run ID는 비교 전에 정규화한다.
- 팀원 3은 baseline-features.jsonl을 입력받아 driving.events의 open과 closed를 출력한다. 특징 자체의 dt를 사용한다. 파일용 gold와 대조할 때만 confirmed 또는 retracted를 만든다. 별도 브로커가 없어도 이 두 사건 전이를 검증할 수 있다.
- 팀원 4는 events.jsonl의 잠정 사건만으로 요청이 생기지 않는지 검사한다. 배치 판정은 tools.prepare의 입력과 가짜 완료 상태를 사용한다. 별도 통합 테스트에서는 실제 G1~G3 산출물만 사용한다.

## 순서·복구와 성능 목표

1. 모든 입력은 중복 도착할 수 있다. Spark가 입력 offset을 체크포인트로 복원한다. foreachBatch가 성공을 반환하기 전에 상태와 발행 대기열을 영속화하고 필수 쓰기를 확인한다. Kafka offset은 직접 커밋하지 않는다. 재시작 시 대기열을 재발행하고 중복 키로 흡수한다. DB는 고유 키와 revision 조건을 둔다.
2. 초기 배포는 역할별 단일 프로세스와 영속 볼륨이다. 토픽 간 처리 순서를 가정하지 않는다. 동일한 체크포인트를 두 쿼리가 공유하지 않는다. 병렬 처리는 쿼리 내부의 Spark 파티션으로 조절한다.
3. 처리 시각은 시뮬레이션 초, 전송 지연은 UTC 벽시계로 분리한다. 역순 허용 폭은 시뮬레이션 0.2초다. 실시간 이미지는 늦어도 이벤트 계산을 막지 않는다. 정확한 재정렬과 보정 규칙은 processing/SPEC.md를 따른다.
4. 시연 목표는 벽시계 20프레임/초로 60초 이상 보낸 정상 실행에서 원본 발행부터 특징 DB 반영까지 p95 1초 이내, Grafana 갱신 주기 1초다. 서로 다른 호스트는 시각을 동기화한다. 실제 입력률, p50/p95, lag, 중복, 지연, 격리, 이미지 업로드 실패를 함께 기록한다. 21행 예제만으로 성능 달성을 주장하지 않는다.

## 마감과 파일 호환

- 주행 중 원본은 Kafka에서, 이미지는 MinIO에서 읽는다. G1은 최종화 시 WORK_ROOT/raw/R에 기존 v1 레코드와 PNG를 복원한다. 원본 v2 바이트, 토픽, 파티션, offset은 별도 보존한다. raw의 _SUCCESS는 배치 입력 완성 표식이다. landing과 _READY는 기존 파일을 다시 처리하는 오프라인 테스트용이다.
- R은 run_id, Q는 request_id, C는 candidate_run_id다. 경로와 수식은 [파일 계약](../contracts/README.md)과 각 SPEC을 따른다. G2가 silver/R에 frames.jsonl, features.jsonl을 쓰고 quality.json으로 마감한다. fail이면 보고서만 둔다. G3은 gold/R에 events.jsonl, evidence.jsonl, profile.json, report.html을 쓰고 metrics.json으로 마감한다. G4는 requests/Q와 comparisons/Q/C를 사용한다.
- 마감 작업은 단계별 단일 작성자다. 임시 형제 디렉터리에서 완성해 교체하고 동일 결과를 재사용한다. 실패 시 이전 성공과 새 실패 파일을 섞지 않는다. 상태와 최종 판정을 DB에도 반영한다. 원본·요청은 불변이다. 파일명으로 들어오는 ID는 UUID로 검증하고 경로 이탈을 차단한다.
- 배치 CLI 마지막 stdout 줄에는 stage, status, path, reason을 담은 JSON을 쓴다. 성공·재사용·비교 판정은 0, 계약 위반 2, 품질 실패 3, 마감 대기 4, 저장 장애 5로 종료한다. 로그는 stderr에 쓴다. serve는 개별 실패를 기록한 뒤 다른 주행을 계속 처리한다.

## 합격 기준

각 파트는 독립적인 입력 재생, 정상·결함·재시작 테스트, 실제 출력 경로와 수치를 PR에 남긴다. 기존 `tools.acceptance`는 종료 후 파일 계약만 검증한다. 실시간 합격에는 [시연 절차](DEMO.md)의 종료 전 알림, 장애 회복과 잠정·확정 결과 대조가 별도로 필요하다. 미실행 항목과 측정되지 않은 수치는 구분한다.
