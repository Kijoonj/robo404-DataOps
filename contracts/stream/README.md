# 주행 중 메시지 계약 v2.0.0

**같은 주행을 두 경로로 처리한다.** CARLA 담당이 Kafka로 발행하면 팀원 1은 전달받은 원본을 보존하고 팀원 2는 동시에 특징을 계산한다. 팀원 3은 급제동을 표시한다. 팀원 4는 주행 종료 후 원본으로 다시 계산한 확정 결과만 비교한다.

## 토픽과 구독자

| 토픽과 JSON Schema | 발행 → 구독 | 발행 단위와 중복 판정 키 |
|---|---|---|
| [carla.run.lifecycle](v2/carla.run.lifecycle.schema.json) | CARLA → 1·2·3·4 | 시작·종료·중단, K와 state |
| [carla.telemetry](v2/carla.telemetry.schema.json) | CARLA → 1·2·3의 DB 저장기 | tick마다 위치·속력·제어, K와 frame_id |
| [carla.sensor.metadata](v2/carla.sensor.metadata.schema.json) | CARLA → 1·2 | 이미지 업로드 성공마다, K와 sensor_id 및 frame_id |
| [carla.sensor.events](v2/carla.sensor.events.schema.json) | CARLA → 1·3 | 충돌·차선 침범 센서 추가 시, K와 sensor_event_id. 초기에는 0건 |
| [driving.features](v2/driving.features.schema.json) | 2 → 3 | 정렬된 프레임과 이미지 상태 갱신, K와 frame_id 및 revision |
| [driving.events](v2/driving.events.schema.json) | 3 → 3의 DB 저장기·4 | 사건 상태 변화, K와 rule_version, event_id, revision |
| [data.quality.events](v2/data.quality.events.schema.json) | 1·2·3 → 3의 DB 저장기·4 | 품질 경고, K와 source_topic, frame_id, code. 같은 경고는 한 건으로 표시 |

K는 UTF-8 Kafka key인 `run_id:vehicle_id`다. 초기에는 한 run에 차량 ego_01 한 대만 허용한다. 모든 토픽은 같은 키 규칙을 쓰고 순서는 각 토픽의 파티션 안에서만 해석한다. 하나의 토픽을 읽는 서로 다른 역할은 consumer group을 공유하지 않는다.

## 형식과 예시

브로커에는 위 스키마를 만족하는 JSON 객체를 UTF-8 value로 보낸다. 오프라인 표준 입출력은 한 줄에 `{"topic": "...", "key": "...", "value": {...}}` 한 건이다. 외부 래퍼를 Kafka value에 이중으로 넣지 않는다. [원본 예시](../../fixtures/stream/v2/baseline.jsonl)와 [변환 결과](../../fixtures/stream/v2/baseline-features.jsonl)는 같은 프레임을 기준으로 연결된다. 정상 예제에서는 telemetry 21건이 최종 특징 21건으로 변환된다.

```json
{"schema_version":"2.0.0","run_id":"11111111-1111-4111-8111-111111111111","vehicle_id":"ego_01","produced_at":"2026-12-01T00:00:00Z","frame_id":106,"simulation_timestamp":10.6,"x_m":2.38,"y_m":0,"z_m":0,"yaw_deg":0,"speed_mps":3.6,"throttle":0,"brake":0.8,"steer":0}
```

- 시간 계산은 simulation_timestamp(초)와 시작 메시지의 metadata.scenario.fixed_delta_seconds를 사용한다. produced_at은 최초 발행 UTC다. 재시도 시 원래 값을 유지한다. 각 단계는 새 메시지에 자기 발행 시각을 찍는다. DB 저장기가 지연 측정용으로 telemetry도 읽어 같은 프레임의 최초 원본 발행 시각과 최초 특징 DB 반영 시각을 대조한다.
- 명세 4판, 스트림 v2.0.0, 기존 파일 v1.0.0은 각각 별도 버전이다. started.metadata에 v1 metadata 전체를 넣고 안팎의 run_id를 맞춘다. v2 telemetry와 sensor.metadata를 v1 파일로 복원할 때 vehicle_id와 produced_at을 제거하고 schema_version을 1.0.0으로 바꾼다. 원본 v2는 별도 보존한다.
- RGB는 MinIO 버킷 `robo404`의 `runs/R/V/rgb/F.png`에 저장한다. R은 run_id, V는 vehicle_id, F는 frame_id다. object_key 필드에는 `rgb/F.png`만 쓴다. URI와 자격 증명은 메시지에 넣지 않는다. 동일 경로의 다른 바이트는 덮어쓰지 않는다.
- 모든 소비자는 파싱과 스키마 검증, key/value 일치 검사를 한다. 첫 유효 레코드를 기준으로 같은 논리 키·동일 내용은 재처리하지 않는다. produced_at만 다른 재발행도 동일 내용이다. 같은 키·다른 내용은 conflict로 분리한다. 파생 메시지는 같은 키의 높은 revision만 반영한다.

## 실행의 시작과 끝

1. CARLA가 started를 발행하고 전송 확인 후 tick을 시작한다. 다른 토픽이 먼저 도착할 수 있으므로 소비자는 K별로 started 이전의 입력을 최대 10초간 내구성 있게 보류한다. 제한 초과 시 timeout과 격리 경로를 남긴다.
2. finished는 발행자가 원본 메시지와 이미지 업로드의 성공을 확인한 뒤 한 번 발행한다. telemetry_count, rgb_count, sensor_event_count는 **발행에 성공한 서로 다른 논리 키 수**다. 재전송은 제외한다. 계획된 개수는 별도로 N=frame_count와 ceil(N/rgb_stride)로 계산한다.
3. finished는 다른 토픽의 처리가 끝났다는 신호가 아니다. 수신자는 각자 구독한 원본 토픽의 고유 건수와 종료 카운터를 맞춘다. 팀원 1은 이때 발행이 끝난 원본 파티션의 끝 offset을 기록하고 해당 지점까지 소비한다. 소비 지연이 있어도 최종화를 서두르지 않는다. 누락이나 초과가 30초 동안 해소되지 않으면 incomplete로 막는다. 지연된 정상 메시지로 복구 시 최종화 작업을 재개한다.
4. 발행 건수는 맞지만 계획보다 적으면 원본을 보존해 배치 품질 검사에서 fail을 기록한다. 전송 중단은 failed와 reason을 남긴다. 종료 신호 없이 마지막 수신 후 60초가 지나면 stalled로 표시하고 완료로 간주하지 않는다. failed, 충돌, 손상, 불완전한 실행은 재실험 자동 제안에서 제외한다.
5. 실시간 사건은 open → closed 순으로 진행한다. 종료 후 원본에서 재계산해 일치하면 confirmed, 사라지거나 검증이 실패하면 retracted로 갱신한다. 실시간에서 놓친 유효 사건도 confirmed로 추가한다. 업로드나 종료 순서가 판정을 바꾸면 안 된다.
