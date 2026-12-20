# ROBO404 · 주행 종료 후 파일 계약 v1.0.0

4판에서 주행 중 전달은 [Kafka 메시지 계약](stream/README.md)을 따른다. 이 문서는 종료 후 재계산과 오프라인 테스트의 입력·출력 기준이다. 데이터가 들어오는 즉시 원본 보관과 실시간 처리를 병행한다.

## 최종 산출물과 추가 파일

[공통 규격](../docs/IMPLEMENTATION.md)과 각 모듈 SPEC.md가 구현 기준이다. 아래 9개 기본 레코드는 그대로 유지하고 다음 파일을 함께 전달한다. 기존 v1.0.0 파일에 새 필드를 넣지 않는다. 새 파일의 자료형은 [확장 스키마](extensions/v1/), 정답은 [확장 예제](../fixtures/extensions/v1/)에 있다.

| 파일 | 키 | 담당과 용도 |
|---|---|---|
| raw/manifest.json | run_id | 1 · 원본 바이트와 파일 목록 검증 |
| silver/features.jsonl | run_id, frame_id | 2 · 상대 시간, 진행량, 잔여 거리, jerk, 제동 전환 |
| gold/evidence.jsonl | run_id, rule_version, event_id | 3 · 사건 직전 제동과 필요 감속, 이미지 구간 |
| gold/profile.json | run_id, rule_version | 3 · 전체 주행의 최대 감속·jerk, 첫 제동, 급제동 시간 |
| requests/proposal.json | request_id | 4 · 제동 거리 변경 근거와 정책 버전 |
| comparisons/evaluation.json | request_id, candidate_run_id | 4 · 비교 제외 사유, 변화량과 다음 행동 |

## 배치 산출물과 소유권

모든 JSON은 UTF-8이다. JSONL 한 줄에 객체 하나를 쓰며 NaN과 Infinity는 금지한다. 파일명에서 확장자를 뺀 이름이 [JSON Schema](v1/) 이름과 일치한다. 예를 들어 `sensors.jsonl`의 각 줄은 `sensors.schema.json`으로 검증한다. 모든 필드는 필수이며 명시적으로 허용한 곳에서만 null을 쓴다.

```text
landing/<run_id>/     오프라인 파일 재처리 전용   metadata.json, telemetry.jsonl, sensors.jsonl, rgb/<frame_id>.png, _READY
raw/<run_id>/         팀원 1 → 팀원 2   복원한 원본, manifest.json과 _SUCCESS
silver/<run_id>/      팀원 2 → 팀원 3   quality.json, 통과 시 frames.jsonl, features.jsonl, frames.parquet 디렉터리
gold/<run_id>/        팀원 3 → 팀원 4   events.jsonl, metrics.json
requests/<request_id>/ 팀원 4 → CARLA 담당  replay_request.json
comparisons/<request_id>/<candidate_run_id>/  팀원 4 → 팀  comparison.json
```

실시간 운영에서 팀원 1은 수신한 원본을 보존하고 종료 대조가 끝나면 v1 형식으로 복원해 raw에 공개한다. _SUCCESS는 배치 재계산용이다. Kafka 소비자는 이 파일을 기다리지 않는다. _READY는 tools.prepare 또는 기존 수집 파일 가져오기에만 사용한다. 예제는 fixtures/v1/{baseline,candidate}/와 fixtures/extensions/v1/에 있다. 스트림 복원 파일은 원본 JSON 직렬화가 달라질 수 있으므로 레코드 값을 대조한다. 기존 파일 복사 모드는 바이트 그대로 대조한다.

- **재전송** 시 같은 run과 같은 파일 내용은 성공으로 처리한다. 기존 원본과 다른 내용은 덮어쓰지 않고 `quarantine/<run_id>/<attempt_id>/`에 원인과 함께 보존한다. 전송 실패는 로컬 파일을 유지하고 재시도한다. 계약 위반은 수정 후 새 run으로 제출한다.
- **실험 재실행**은 항상 새 `run_id`를 쓴다. 한 요청을 중복 수신하면 기존 실행 상태를 반환한다. 새 실험은 새 `request_id`를 발행한다. 재처리는 기존 원본에서 같은 키로 결과를 다시 만들어 중복 누적을 막는다.
- **단계 실패** 시 팀원 1의 형식·파일 오류는 격리 로그에 남긴다. 팀원 2의 의미 검증 실패는 `quality.json`만 공개한다. 팀원 3은 실패한 run의 지표를 생성하지 않는다. 팀원 4는 지표가 없거나 품질이 실패한 쌍에 `ineligible`과 사유를 기록하고 차이는 null로 둔다.

## 파일별 키와 규칙

| 파일 | 식별 키 | 합의할 내용 |
|---|---|---|
| [metadata](v1/metadata.schema.json) | run_id | 1회 실행의 설정 스냅샷. scenario.scenario_id, 맵, 날씨, 시작 위치·방향, 차종, 초기 속도, 정지 목표, 주기·길이, RGB 간격을 저장한다. agent_version, 제동 거리, carla_version, git_commit, random_seed, source와 UTC 시작 시각도 고정한다. 기준 실행의 request_id는 null이다. |
| [telemetry](v1/telemetry.schema.json) | run_id, frame_id | 매 tick의 CARLA world 위치(m), yaw(도), 비음수 속력(m/s), throttle·brake 0~1, steer -1~1. 프레임 t의 관측으로 결정해 다음 tick에 사용할 명령을 같은 행에 쓴다. |
| [sensors](v1/sensors.schema.json) | run_id, frame_id, sensor_id | rgb_front의 측정 프레임과 시각, run 원본 기준 상대 object_key, size_bytes, sha256. 실제 바이트는 별도 PNG에 둔다. |
| [frames](v1/frames.schema.json) | run_id, frame_id | 정렬 및 중복 제거된 telemetry에 accel_mps2와 rgb_key 추가. 첫 가속도와 RGB 비수집 tick의 참조는 null이다. |
| [quality](v1/quality.schema.json) | run_id | 기대·고유 프레임 수, 동일 중복, 결측, 잘못된 행, RGB 오류, 시간 오류, 값 충돌 건수와 pass/fail. |
| [events](v1/events.schema.json) | run_id, rule_version, event_id | 급제동 시작·종료 프레임 양끝을 포함한다. peak_decel_mps2는 감속 크기의 최댓값이다. 사건이 없으면 빈 파일이다. |
| [metrics](v1/metrics.schema.json) | run_id, rule_version | 급제동 횟수, 정지 목표 대비 최종 위치 오차(m), 마지막 속력(m/s). |
| [replay_request](v1/replay_request.schema.json) | request_id | 기준 run·발단 이벤트를 참조한다. CARLA 담당은 기준 metadata를 복제하고 요청의 Agent 버전과 제동 거리를 적용한다. 실행별 ID와 시각은 새로 기록한다. |
| [comparison](v1/comparison.schema.json) | request_id, candidate_run_id | 기준·변경 run ID, decision, reason, hard_brake_delta. 비교 불가 시 차이는 null이다. |

## 시간과 품질 처리

- `frame_id`는 CARLA 월드의 정수 프레임이다. `simulation_timestamp`는 해당 월드의 시뮬레이션 경과 초다. 센서 도착 순서나 시스템 시각으로 조인하지 않는다. 실행 간 그래프는 각 실행의 첫 시각을 뺀 상대 시간으로 정렬한다.
- 첫 프레임 F부터 `frame_count`개를 기대한다. RGB는 `(frame_id - F) % rgb_stride == 0`인 프레임에서만 기대한다. CARLA 담당은 이 일정에 맞춰 캡처 프레임을 선택한다. 팀원 2는 누락·예정 외 참조와 다른 프레임의 이미지 연결을 RGB 오류로 기록한다.
- 팀원 2는 키 기준으로 정렬한다. 완전히 같은 중복은 추가 행 수만 집계하고 1건만 남긴다. 같은 키에 값이 다르면 충돌이다. 범위 밖 프레임, 다른 run ID, 비정상 수치는 invalid_rows에 기록한다. 누락 수는 기대 집합과 유효 고유 프레임 집합의 차이다.
- 기대 시각은 첫 시각에 `(frame_id - F) × fixed_delta_seconds`를 더한 값이다. 기대 시각 및 센서와 telemetry 간 허용 오차는 0.00001초로 고정한다. 변경이 필요하면 실제 장시간 run의 오차를 측정한 뒤 계약을 갱신한다.
- 동일 중복만 허용한다. 나머지 오류가 하나라도 있거나 기대 수와 고유 프레임 수가 다르면 fail이다. 누락을 보간해 평가하지 않는다. 원본 재처리로 복구할 수 없는 결측은 새 run을 요청한다. 스트림에서 충돌 또는 손상이 발견되면 종료 카운터가 맞아도 확정하지 않는다.

## 급제동 분석과 재실험

v1은 전진 직선 정지 실험에 한정한다. 아래 수치는 팀의 첫 시연을 위한 가설이며 차량 안전 기준으로 사용하지 않는다.

1. 팀원 2가 연속 프레임의 속력 차를 `fixed_delta_seconds`로 나누고 소수점 6자리로 반올림한다. 팀원 3은 `accel_mps2 <= -3.0`인 연속 구간이 0.3초 이상이면 1건으로 센다. 구간 길이는 해당 차분 개수 × 주기다. 이벤트 ID는 `hard_brake-<첫 차분의 종료 frame_id>`이고 규칙 버전은 `hard_brake.v1`이다.
2. 팀원 3은 첫 위치에서 마지막 위치까지의 변위를 시작 방향에 투영한다. `stop_error_m = Δx × cos(yaw) + Δy × sin(yaw) - target_distance_m`이며 시작 yaw를 라디안으로 변환한다. 양수는 목표 통과, 음수는 미달이다. 이벤트 전후 1초를 조회하고 해당 구간의 RGB만 표시한다.
3. 팀원 4는 기준 이벤트를 하나 선택해 제동 시작 거리만 변경한다. CARLA 담당은 동일한 주행 코드로 요청을 적용한다. 두 run의 scenario 전체, source, random_seed, carla_version, git_commit, agent_version, rule_version이 일치해야 한다. 기준 이벤트 존재, 요청과 결과의 ID·설정 연결, 서로 다른 run ID, 두 품질 pass도 확인한다.
4. 비교 불가 조건을 먼저 검사한다. 통과하면 `hard_brake_delta = 변경 횟수 - 기준 횟수`다. 변경 주행의 절대 정지 오차가 0.5m를 초과하거나 마지막 속력이 0.1m/s를 초과하거나 횟수가 증가하면 `regressed`다. 나머지는 차이가 음수면 `improved`, 0이면 `no_gain`이다. 한 쌍의 판정만으로 설정을 자동 배포하지 않는다.

### 합성 데이터의 기대값

| 항목 | 기준 | 변경 |
|---|---:|---:|
| 제동 시작 거리 | 2 m | 4 m |
| 월드 프레임 | 100~120 | 300~320 |
| 텔레메트리 / RGB | 21 / 5 | 21 / 5 |
| 급제동 | 106~115, 1건 | 0건 |
| 최대 감속 크기 | 4 m/s² | 2 m/s² |
| 정지 오차 / 최종 속력 | 0 m / 0 m/s | 0 m / 0 m/s |

두 실행의 예상 판정은 `improved`, 차이는 -1이다. 합성 데이터는 단계별 기대값을 보여주며 실제 CARLA 성능을 나타내지 않는다. 실차량 접촉, 차선 이탈 등은 별도 센서 계약을 추가한 뒤 분석한다.

### 각 모듈이 추가할 장애 테스트

| 입력에 가할 변경 | 담당과 기대 동작 |
|---|---|
| RGB 파일 1바이트 변경, 업로드 도중 중단 | 팀원 1이 손상 파일을 격리하고 미완료 run을 공개하지 않는다. |
| 기준 telemetry에서 frame_id=106인 행을 한 번 더 전송 | 팀원 2가 duplicates=1, unique_frames=21, pass로 보고한다. 팀원 3의 급제동은 1건이다. |
| 같은 키에 다른 속력 추가, 또는 107 프레임 삭제 | 팀원 2가 각각 conflicts=1 또는 missing_frames=1로 실패시킨다. |
| 기준 급제동을 0.2초와 0.3초로 각각 구성 | 팀원 3이 0건과 1건을 산출한다. |
| seed 변경, 또는 변경 주행의 최종 정지 오차를 -4m로 설정 | 팀원 4가 각각 ineligible과 regressed를 기록한다. |
