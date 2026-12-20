# 팀원 2 · 실시간 특징 계산과 종료 후 품질 검증

**발표 질문**은 “순서가 뒤섞인 센서 데이터에서 제동 명령과 실제 감속을 어떻게 구분하는가?”이다. 한 tick에 한 행을 만들고, 실제로 촬영하지 않은 프레임과 유실된 이미지를 구별한다.

## Spark 구현 범위

features 쿼리는 foreachBatch 경계에 걸친 정렬 버퍼와 RGB revision을 유지한다. Spark SQL Window의 lag로 가속도·jerk·제동 전환을 계산한다. 시각을 정수 마이크로초로 바꿔 rangeBetween(-4999999, 0)으로 5초 창을 만든다. 배치에서는 원본 행 순번을 보존해 row_number로 첫 유효 행을 선택하고 기대 프레임과 left_anti join으로 누락을 찾는다. 실시간 결과를 복사하지 않고 raw에서 재계산한다. [공통 실행·복구 규격](../docs/SPARK.md)을 따른다.

## 주행 중 · 상태를 유지하는 변환

`python -m processing serve --root ROOT`는 Spark features 쿼리로 lifecycle, telemetry, sensor.metadata를 직접 읽는다. 실시간 처리는 _READY와 _SUCCESS를 기다리지 않는다. [스트림 계약](../contracts/stream/README.md)을 기준으로 `stream.py`에 메시지 한 건을 받아 0개 이상의 결과를 내는 처리기와 종료 시 버퍼를 비우는 함수를 구현한다.

1. run_id와 vehicle_id별로 시작 정보, 최대 관측 시각, 다음 기대 frame_id, 미정렬 버퍼, 직전 두 관측, 5초 창, 센서 참조, 이미 발행한 revision을 유지한다. 같은 논리 키의 중복은 계산에 다시 넣지 않는다. 상충하면 conflict 경고를 보낸다.
2. 워터마크 W는 해당 차량의 최대 telemetry 시뮬레이션 시각에서 0.2초를 뺀 값이다. 센서 시각으로 전진시키지 않는다. 예상 시각이 W 이하인 프레임부터 오름차순으로 한 번 내보낸다. 시작 t0는 F의 telemetry다. F가 늦으면 버퍼링하고 끝까지 없으면 invalid 경고 후 최종 품질에서 제외한다. 종료 카운터 대조가 끝나면 남은 버퍼를 즉시 비운다.
3. W를 지난 빈 프레임은 gap 경고를 내고 이후 행을 계속 처리한다. 누락 전후를 차분하지 않는다. 직전 값이 없으면 accel은 null, 유효한 연속 가속도 둘이 없으면 jerk는 null이다. 단절 직후에는 최초 프레임을 제외하고 brake_onset=false로 둔다. 이미 마감한 프레임의 지연 도착은 late 경고와 원본 보존 대상으로 보내고 실시간 이력을 다시 계산하지 않는다. 최종 배치에서는 지연분도 포함한다.
4. 같은 K·frame_id의 RGB만 조인한다. 비촬영은 not_scheduled, 미도착은 pending, 도착은 available이다. 처음 발행은 revision=0이다. pending 상태에서 예상 시각+0.5초를 W가 지나거나 종료 버퍼를 비워도 없으면 missing과 rgb_missing을 기록한다. 이후 참조가 도착하면 available로 한 번 더 갱신한다. 상태 변화마다 같은 키의 revision을 1 올리고 rgb_key만 함께 교체한다. 사진을 기다리느라 가속도 계산을 멈추지 않는다.
5. driving.features는 v1 frames와 features를 같은 프레임에서 합친 평면 레코드에 v2 공통 필드, fixed_delta_seconds, rgb_status, revision, 5초 지표를 더한다. 창은 (t−5, t]이다. speed_mean_5s_mps는 실제 프레임 속력 산술평균, peak_decel_5s_mps2는 유효 가속도에 대한 max(0, −min(a))이며 전부 null이면 null이다. 부분 창도 즉시 발행한다. 사진 갱신은 창에 넣지 않는다.
6. 상태·offset·발행 대기열을 함께 복구한다. 예제에서 107번과 108번의 도착 순서를 바꿔도 결과는 동일해야 한다. 107번이 워터마크 뒤에 오면 잠정 경고가 나고 배치에서는 21행으로 회복된다. 105번 사진 지연 시 같은 프레임을 갱신하되 출력 프레임 수는 21개다.

정상 종료 시 lifecycle 카운터와 수신 건수를 맞추고 남은 프레임·센서 상태 갱신까지 Kafka 전송을 확인한 뒤 `ROOT/live/R/features.done`을 원자적으로 생성한다. 실패한 run에는 성공 표식을 쓰지 않는다. 이 표식은 종료 대조에만 사용한다.

## 종료 후 · 원본 전체 재계산

docs/IMPLEMENTATION.md를 따른다. `processing/stage.py`의 `process(root, run_id, output_root) -> Path`가 raw/R을 읽고 silver/R 경로를 반환한다. _SUCCESS가 없으면 waiting이다. raw의 내용 검증은 팀원 1의 책임이다. manifest는 출처 확인용이며 이 단계에서 해시를 다시 계산하지 않는다. 확정 분석은 pass 결과만 사용한다. 팀원 4는 실패 보고서도 읽는다.

현재 `python -m processing`은 입력 요약이다. 구현 후 실행한다.

```bash
python -m processing run --root work/inputs --run-id 11111111-1111-4111-8111-111111111111 --out work/output
python -m unittest processing.test_stage -v
python -m tools.acceptance processing
```

배치 재계산 시 원본을 재정렬하고 아래 규칙을 독립 적용한다. pass이면 frames.jsonl과 features.jsonl을 키로 합쳐 silver/R/frames.parquet에도 기록한다. 중복 열은 한 번만 두고 nullable을 보존한다. Spark DataFrameWriter의 ZSTD 압축을 사용한다. frames.parquet은 part 파일을 담는 디렉터리다. fail이면 Parquet도 내보내지 않는다. Parquet을 다시 읽어 두 JSONL의 키·행 수·값과 대조한다.

## 배치 변환 1 · 키, 시간, 품질 보고서

1. metadata에서 첫 프레임 F, 설정 개수 N, 주기 dt, 촬영 간격 S를 읽는다. 기대 집합은 F 이상 F+N 미만의 정수다. 스키마 위반, 다른 run, 범위 밖의 행은 행당 invalid_rows를 1 올리고 제외한다. 메타데이터 자체가 없거나 잘못되면 수치를 지어내지 않고 오류 종료한다.
2. telemetry 키는 run_id와 frame_id, sensors 키는 여기에 sensor_id를 더한다. 파일 각각에서 키별로 첫 유효 행을 대표로 둔다. 대표와 값이 같은 추가 행마다 duplicates, 다른 추가 행마다 conflicts를 올린다. JSON 객체 값으로 비교한다. unique_frames는 telemetry 대표 키 수이고 missing_frames는 N에서 이 수를 뺀 값이다.
3. frame_id 오름차순으로 정렬한다. 시각은 시뮬레이션 초다. F의 시각을 t0로 두고 telemetry가 `t0+(i-F)×dt`에서 벗어나면 해당 프레임마다 timing_errors를 올린다. F가 없으면 기준 시각 검사를 생략하고 결측으로 실패시킨다. 센서와 대응 telemetry 시각도 행 쌍당 한 번 검사한다. 허용 오차는 절댓값 0.00001초 이하다.
4. RGB는 `(i-F) % S == 0`에서만 기대한다. 예정된 센서 행 누락, 예정 외 행, 짝이 없는 센서, 잘못된 경로, 파일 부재 중 하나 이상이면 해당 프레임당 rgb_errors를 한 번 올린다. 올바른 경로는 `rgb/{i}.png`다. 비촬영 시점에 최근 이미지를 채워 넣지 않는다.
5. quality.json은 expected_frames=N과 모든 카운터를 기록한다. duplicates만 허용하며 다른 오류가 하나라도 있으면 fail이다. 실패 폴더에는 quality.json만 남기고 누락 ID와 오류 코드 예시를 종류별 최대 5개까지 로그로 남긴다. 결측을 보간하지 않는다.

## 변환 2 · frames와 features

통과한 주행만 두 JSONL을 동일한 키와 순서로 N행씩 쓴다. frames는 원본 telemetry 필드를 보존하고 accel_mps2, rgb_key만 추가한다. features는 별도 파일이다. θ는 spawn_yaw_deg를 라디안으로 바꾼 값이다.

| 열 | 계산 규칙 | 경계 |
| --- | --- | --- |
| accel_mps2 | (현재 속력−직전 속력)/dt | 첫 행 null, 소수 6자리 |
| rgb_key | 같은 프레임의 object_key | 비촬영 시 null |
| elapsed_s | (i−F)×dt | 첫 행 0 |
| progress_m | (x−x₀)cosθ+(y−y₀)sinθ | 실제 첫 위치 기준, 이동거리 누적과 다름 |
| remaining_m | target_distance_m−진행량 | 초과 시 음수 유지 |
| jerk_mps3 | (현재 저장 가속도−직전 저장 가속도)/dt | 처음 두 행 null |
| brake_on | 현재 brake가 0.05 이상 | Boolean |
| brake_onset | 현재 on이고 직전 off | 시작 직전은 off로 가정 |

위치 계산은 원본으로 수행한 뒤 각 열에 반올림한다. 명령 i는 그다음 tick에 영향을 준다. onset을 감속이 관측된 시점으로 이동하지 않는다.

## 숫자와 장애 테스트

- 기준 105번은 경과 0.5초, 잔여 2m, onset=true, 가속도 0이다. 106번은 사진 없음, 진행량 2.38m, 가속도 −4, jerk −40이다. 116번의 jerk는 +40이다. 변경 300번은 onset=true다.
- 순서 뒤섞기와 동일 행 복제는 통과하고 21행을 유지한다. 107번 삭제는 missing_frames=1, 105번 센서 제거는 rgb_errors=1이다. 101번 사진 부재는 정상이다. 동일 키 속력 변경 행 추가, 시각 오차, 다른 run 혼입은 각각 실패한다.
- 첫 프레임 0 이외, yaw 90도, dt 0.05, 센서 간격 3인 독립 입력도 테스트한다. pass 후 같은 출력 경로에 fail을 쓰면 기존 프레임이 남지 않아야 한다.
