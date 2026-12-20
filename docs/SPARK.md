# Spark 공통 실행 규격 · 4판

네 파트 모두 PySpark를 사용한다. 주행 중에는 Spark Structured Streaming의 마이크로 배치로 새 데이터를 처리한다. 종료 후에는 Spark SQL과 DataFrame으로 원본을 다시 계산하고 잠정 결과와 대조한다. Kafka 토픽 v2와 파일 v1의 필드 및 판정 기준은 유지한다.

## 1. 서비스 실행 환경

Spark 서비스에는 Python 3.11 또는 3.12와 Java 17을 사용한다. `JAVA_HOME`을 Java 17 설치 경로로 지정하고 프로젝트 루트에서 `python -m pip install -r requirements-spark.txt`로 공통 의존성을 설치한다. CARLA 실행 환경과 분리한다.

## 2. 서비스별 Spark 작업

| 책임 | 쿼리 이름의 끝부분 | Kafka 입력 → 출력 | 종료 후 Spark 작업 |
|---|---|---|---|
| 1 수집 | archive | carla.* 4종 → MinIO 원본, 격리 및 품질 경고 | 실제 offset별 중복 확인, 원본 건수와 파일 manifest 대조 |
| 2 변환 | features | lifecycle, telemetry, sensor.metadata → driving.features, 품질 경고 | 누락·순서·센서 검사, Window로 특징 재계산, Silver Parquet |
| 3 사건 | events | lifecycle, driving.features, sensor.events → driving.events, 품질 경고 | 구간과 제동 근거 조인, Gold 집계, 잠정 사건과 대조 |
| 3 저장 | serving | lifecycle, telemetry, driving.features, driving.events, data.quality.events → PostgreSQL | DB 지연·사건 수 검증, Grafana 표시 |
| 4 실험 | finalizer | lifecycle, driving.events, data.quality.events → 주행 상태·작업 대기열 | 기준·후보 조인, 제외 사유, 변화량, seed별 회귀 요약 |

공통 시작점은 [shared/spark.py](../shared/spark.py)다. `session`, `kafka_source`, `start_query`를 사용한다. 아래는 각자의 `serve`에서 구현할 연결 예다. handle_batch는 담당자가 구현하는 동기 함수다.

```python
from shared.spark import session, kafka_source, start_query

spark = session("processing")
source = kafka_source(spark, "features")
query = start_query(source, root, "features", handle_batch)
query.awaitTermination()
```

- 로컬은 SPARK_MASTER=local[2], SPARK_SHUFFLE_PARTITIONS=4로 시작한다. 통합은 한 서버에서 각 역할을 별도 프로세스로 실행하고 동일한 WORK_ROOT를 마운트한다. 호스트는 localhost:9092, Compose 내부는 kafka:29092, 외부 CARLA는 서버의 접근 가능한 advertised listener를 사용한다. 자격 증명은 저장소에 넣지 않는다.
- PySpark 3.5.7과 Scala 2.12용 Kafka 커넥터를 맞춘다. 서비스 실행 전 셸에 `export PYSPARK_SUBMIT_ARGS="--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7 pyspark-shell"`을 설정한다. 첫 실행은 Maven 접근이 필요하므로 통합 이미지에 미리 캐시한다.
- 실시간 원본은 Kafka에서 직접 읽는다. Spark Kafka source의 binary key/value와 topic, partition, offset, timestamp를 유지한다. 토픽별 명시적 StructType과 from_json을 쓰고 JSON Schema 및 키 일치를 별도로 검증한다. null 파싱 결과를 조용히 버리지 않는다. 출력은 UTF-8 key와 계약 JSON value로 직렬화한다.
- archive는 1초, 나머지는 250ms 처리 주기로 시작한다. maxOffsetsPerTrigger=500은 쿼리 입력량 제한이다. 실제 실행 시간과 지연은 측정한다. 첫 실행은 earliest, 이후에는 체크포인트가 기준이다. failOnDataLoss=true를 유지한다. 각 역할은 전용 groupIdPrefix를 쓰며 고정 kafka.group.id나 수동 offset 커밋을 사용하지 않는다.

## 3. 상태와 복구

1. 쿼리마다 `WORK_ROOT/checkpoints/v4/{role}`를 단독 사용한다. checkpoint와 별개로 `WORK_ROOT/state/v4/{role}.sqlite`에 처리한 입력 좌표, K별 처리 상태, 발행 대기열을 트랜잭션으로 저장한다. 교육용 단일 드라이버에서만 SQLite를 사용한다. Spark 작업자가 같은 DB 파일을 동시에 수정하지 않는다.
2. foreachBatch는 동일 batch_id로 다시 실행될 수 있다. 드라이버에서 제한된 배치의 상태와 대기열을 함께 반영한다. 재시작 시 미전송 항목부터 보내고 전송 확인 후 완료로 표시한다. 필수 쓰기 실패를 예외로 전파한다. Kafka 재전송은 논리 키와 revision으로 흡수하고 MinIO는 원본 좌표, DB는 고유 키로 멱등 처리한다. 외부 저장소까지 exactly-once를 가정하지 않는다.
3. 동일 토픽·파티션은 offset 순으로 읽는다. 서로 다른 토픽 사이에는 순서 보장이 없다. 각 마이크로 배치 안에서 telemetry를 offset 순으로 재생하며 K별 최대 시각과 미정렬 상태를 갱신한다. 입력을 frame_id 순으로 먼저 정렬해 지연을 감추지 않는다. Spark 전역 withWatermark는 시뮬레이션마다 초기화되는 시각을 구별하지 못하므로 K별 0.2초 경계를 대체하지 않는다.
4. 주행별 경계까지 확정한 프레임에 이전 두 관측과 직전 5초 이력을 붙여 Spark Window를 계산하고 새 결과만 보낸다. 재시작 시 이미 발행한 revision, 열린 사건, 처리 중인 run도 복원한다. finished의 건수 대조와 마지막 배치 전송 확인 후 표식을 원자적으로 쓴다. 마감 대기와 시간 초과 확인은 빈 배치 호출에 의존하지 않는 드라이버 루프에서 진행한다.
5. G1의 archived와 raw/_SUCCESS가 있으면 G4가 배치 정제를 시작한다. G2의 features.done 이후 G3은 Kafka에서 읽은 목표 끝 offset까지 처리한 뒤 events.done을 쓴다. 끝 offset은 다음에 읽을 위치다. 목표와 대조할 값은 성공한 쿼리 진행 기록의 파티션별 endOffset이다. G4는 두 표식과 품질 pass를 모두 본 뒤에만 G3 확정 분석을 호출한다. 실패는 철회 경로로 보낸다.
6. Spark는 분석과 집계를 수행한다. HTTP 업로드, 시뮬레이터 tick, UUID 발급, 재실험 실행, DB 트랜잭션과 외부 명령 호출은 드라이버나 별도 워커가 맡는다. 재시도될 수 있는 UDF에서 실행하지 않는다. 전체 주행 데이터를 드라이버에 collect하지 않는다. JSONL 단일 파일이 필요하면 정렬된 결과를 toLocalIterator로 순차 출력한다.

## 4. 시연에서 검증할 것

- 정상·중복·역순·late·drop·delay-rgb·failed를 [리허설](DEMO.md)대로 실행한다. 체크포인트 복원 전후 입력 좌표와 출력 건수를 비교한다. DB 쓰기 직후 강제 종료하고 같은 이벤트가 하나의 행으로 남는지 확인한다.
- G1은 Prometheus와 수집 설정을, 각 담당자는 Spark 쿼리 진행 지표를, G3은 Grafana의 운영 화면을 맡는다. 드라이버가 최근 성공한 StreamingQueryProgress에서 입력률, 처리율, 배치 소요 시간과 endOffset을 읽어 /metrics로 노출한다. Kafka 최신 끝 offset과의 차이를 파티션별로 집계한다. 고정 consumer group의 committed offset에 의존하지 않는다. 라벨은 role, topic, partition으로 제한한다.
- G3 저장기는 같은 run_id·vehicle_id·frame_id의 최초 telemetry.produced_at과 최초 특징 DB 반영 UTC를 별도로 기록한다. 도착 순서에 관계없이 조인하고 사진 revision은 제외한다. 60초 이상 20Hz에서 p50·p95, lag, 처리율, 재시작 소요 시간을 기록한다. 1초 p95는 목표다. Spark 시작 시간과 정상 구간 측정을 구분하고, 미달 시 배치 주기와 shuffle 파티션 수를 바꿔 다시 측정한다.
- 발표에는 Spark UI의 실행 계획, 체크포인트 재시작 기록, 잠정·확정 차이와 Grafana 캡처를 남긴다. 합성 입력과 실제 주행의 측정값을 구분한다.

공식 참고 자료는 [Spark Kafka 통합](https://spark.apache.org/docs/3.5.7/structured-streaming-kafka-integration.html)과 [Structured Streaming 가이드](https://spark.apache.org/docs/3.5.7/structured-streaming-programming-guide.html)다.
