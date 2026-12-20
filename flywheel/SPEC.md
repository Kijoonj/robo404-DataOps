# 팀원 4 · 주행 마감, 재실험과 회귀 검사

**발표 질문**은 “무엇을 근거로 설정을 바꿨고, 다음 버전에서도 같은 문제가 재발하지 않는다고 어떻게 확인할까?”이다. 이 파트가 만드는 것은 사건 선택기, 설정 제안기, 재실험 요청, 비교 판정, 반복 실험 기록이다. 분석 화면에서 사람이 4m를 입력해야만 작동하는 방식은 완료로 보지 않는다.

## Spark 구현 범위

finalizer가 Spark로 최신 사건 revision과 품질 경고를 집계하고 주행별 작업을 영속 대기열에 기록한다. 별도 워커가 마감 조건을 확인하고 단계별 CLI를 호출한다. PySpark로 기준·후보·요청·품질 결과를 조인하고 Spark SQL로 조건별 유효 쌍 수, 개선율, 중앙값, 서로 다른 seed 수와 회귀 건수를 계산한다. 누락된 후보와 사건 0건을 구별한다. 제안 파일 발급과 재실험은 집계 재시도와 분리한다. [공통 실행·복구 규격](../docs/SPARK.md)을 따른다.

## 실시간 관찰과 최종화 절차

`python -m flywheel serve --root ROOT`는 Spark finalizer 쿼리로 lifecycle, driving.events, data.quality.events를 구독한다. open은 관찰용이다. 주행 중에는 설정을 바꾸거나 재실험을 발행하지 않는다. 종료 후에만 아래 검증을 통과해 요청을 생성한다.

1. run_id별로 started → running → draining → validating → finalized 또는 excluded 상태를 기록한다. `ROOT/finalization/R/state.json`에 run_id, state, completed_steps, reason, updated_at을 저장한다. 재시작 시 미완료 단계부터 이어가고 R별 단일 실행 잠금을 둔다. 종료 중복 수신으로 새 요청을 만들지 않는다.
2. finished 이후에는 G1의 archive/R/status.json이 archived이고 raw/R/_SUCCESS가 존재하는지 모두 확인한다. incomplete 또는 stalled는 대기 후 재확인한다. failed와 quarantined는 제외한다. G1과 G2가 처리 중인 경우 데이터가 없다는 이유로 성능 저하를 판정하지 않는다.
3. `python -m flywheel finalize --root ROOT --run-id R`가 배치 조율의 재시도 진입점이다. 팀원 2의 processing run, 3의 analytics run을 차례로 호출한다. 각 단계는 공통 규격의 종료 코드와 파일을 확인하고 영속 상태를 갱신한다. 분석기의 실시간 소비를 마감하려면 G2가 수신한 최종 원본까지 처리하고 driving.features 전송을 확인한 뒤 `ROOT/live/R/features.done`을 남긴다. G3가 그 뒤의 토픽 끝 offset까지 소비하고 `ROOT/live/R/events.done`을 쓰면 사건 대조를 진행한다. 두 표식은 해당 run의 고유 ID로 분리한다. 30초를 넘기면 지연 사유와 함께 대기하고 재시도한다.
4. 품질 fail이면 gold는 발행하지 않는다. 팀원 3의 `analytics retract --root ROOT --run-id R`를 호출해 잠정 경보를 철회한다. 중단·격리에도 같은 절차를 쓴다. 요청과 연결된 실패 후보는 평가에서 제외한 사유를 남긴다. 요청이나 metadata가 복구 불가능하면 상태 기록만 남긴다.
5. 통과한 기준은 propose로 요청 하나를 만들고, 통과한 후보는 metadata.request_id로 기존 요청을 찾아 compare한다. 두 실행의 최종 지표가 있어야 한다. 이후 summarize를 다시 만든다. 실시간 사건 수, 확정 건수, 철회·추가 건수와 차이 원인을 보고한다. 잠정 경고만으로 품질을 실패시키지 않는다.
6. 실제 CARLA 재시작은 시뮬레이션 담당의 명시적 replay 명령으로만 수행한다. 요청과 결과는 WORK_ROOT의 requests와 comparisons에 유지한다. 공용 서버의 실험 순서와 월드 tick 관리는 CARLA 담당에게 있다.

## 1. API와 실행 순서

docs/IMPLEMENTATION.md를 따른다. run_id는 기준 B, request_id는 Q, candidate_id는 C로 줄여 쓴다. root에서 읽고 output_root에 쓴다. 현재 `python -m flywheel`은 입력 요약만 보여준다. 구현할 함수는 flywheel/stage.py에 둔다.

| 함수 | 동작과 반환 |
| --- | --- |
| propose(root, run_id, output_root) | 사건 선별과 거리 계산 후 요청 Path 반환. 조치 대상이 없으면 None과 no_action 사유 |
| request_replay(root, run_id, event_id, distance_m, output_root) | 선택한 사건과 정책 계산값을 재검증하고 requests/Q/replay_request.json 경로 반환 |
| compare(root, request_id, candidate_id, output_root) | comparisons/Q/C/comparison.json 경로 반환. 비교 불가도 판정 결과에 포함 |
| summarize(root, output_root) | 기존 비교에서 반복 실험별 상태를 재계산해 reports/regression.html 경로 반환 |

아래는 **구현 후** 독립 실행 예시다. 첫 명령이 새 Q를 만들고 두 번째는 예제에 이미 연결된 과거 Q를 평가한다. 새 요청을 과거 C에 임의로 연결하지 않는다.

```bash
python -m flywheel propose --root work/inputs --run-id 11111111-1111-4111-8111-111111111111 --out work/output
python -m flywheel compare --root work/inputs --request-id 33333333-3333-4333-8333-333333333333 --candidate-id 22222222-2222-4222-8222-222222222222 --out work/output
python -m unittest flywheel.test_stage -v
python -m tools.acceptance flywheel
```

## 2. 어떤 사건을 다시 시험할지 고른다

1. 기준 raw/B/metadata.json과 silver/B/quality.json을 읽는다. quality가 fail이면 quality_failed, 기준에 request_id가 이미 있으면 candidate_not_baseline으로 제안을 중단한다. 후보를 다시 자동 요청해 무한 반복하지 않는다. 다음 회차는 새 기준 run으로 시작한다.
2. gold/B의 metrics, events, evidence, profile을 읽는다. 지표 개수와 사건 수, 사건·근거의 일대일 키, run ID와 rule_version을 확인한다. 모순은 invalid_join이다. 사건 0건이면 no_event다.
3. 사건마다 직전 제동 명령이 있고 잔여 거리가 양수이며 required_decel_mps2가 3.0 이상이어야 한다. 조건 미달 사건은 증거 화면에 남기되 설정을 자동 제안하지 않는다. 전부 제외되면 insufficient_evidence다.
4. 적격 사건을 **필요 감속 내림차순 → 최대 감속 내림차순 → 사건 지속시간 내림차순 → 시작 프레임 오름차순**으로 정렬한다. 아래 정책으로 실제 증가 가능한 첫 건만 요청한다. 모두 상한이면 distance_cap이다. no_action은 요청 파일을 만들지 않고 stdout에 사유를 남긴다.

## 3. 제동 거리를 계산해 한 번만 요청한다

정책 버전은 early_brake.v1이다. v는 선택 사건의 brake_speed_mps, d는 현재 설정, L은 scenario.target_distance_m이다. 원하는 감속 크기를 2m/s²로 고정한다. 아래 수식은 등감속 정지 모델에 따른 실험 가설이다.

```text
ideal_m = v² / (2 × 2.0)
grid_m = ceil(ideal_m × 2 − 1e-9) / 2
new_m = round(min(L, d + 2.0, max(d + 0.5, grid_m)), 6)
```

new_m이 d보다 커야 한다. 0.5m 격자로 올림한 뒤 시작 지점과 회차당 +2m 한도를 적용한다. 예제는 v=4, 남은 거리 2m에서 필요 감속이 4m/s²다. 목표 감속 2m/s²에 필요한 거리는 4m이므로 2m에서 4m로 앞당긴다. 이때 brake 세기나 Agent 코드를 별도 실험 변수로 변경하지 않는다.

- 결정 근거를 proposal.json에 먼저 쓰고 기존 v1 replay_request.json을 마지막에 쓴다. 두 파일 모두 B, Q, trigger_event_id를 공유한다. proposal에는 정책, 변경 전후 거리, 제동 당시 속력·잔여 거리, 목표·필요 감속을 담는다. 호출자가 임의로 다른 거리를 주면 policy_mismatch로 거부한다.
- 신규 Q는 UUID4다. output_root/requests에서 기준 ID, 사건 ID, 정책 버전, 새 거리가 같은 완성 요청이 있으면 기존 Q를 재사용한다. 같은 키로 두 요청이 생기면 ambiguous_request로 중단한다. 실제 재전송은 같은 파일만 전달한다.
- **비동기 경계**는 요청 파일이다. CARLA 담당이 Q를 읽고 새 C의 metadata.request_id에 넣는다. 자동으로 서버를 띄우거나 처리 중인 후보를 실패로 기록하지 않는다. C가 생긴 후에만 명시적으로 compare를 실행한다.

## 4. 비교 가능한지 먼저 판정한다

root/requests/Q/replay_request.json에서 B를 얻고 두 run의 metadata, quality, gold 결과를 각각 읽는다. Q 자체가 없으면 waiting, 요청 구조가 유효하지 않아 B를 식별할 수 없으면 invalid_request다. B와 C가 지정된 이후 다음 검사를 순서대로 수행한다. 아래 코드 순서로 중복 없이 failed_checks에 담고, 선행 자료가 없어 검사할 수 없는 항목은 건너뛴다. 하나라도 실패하면 ineligible, reason은 첫 코드, 세 delta는 모두 null, next_action은 repair_data다.

| 순서와 코드 | 실패 조건 |
| --- | --- |
| 1 missing_metadata | 어느 한쪽 metadata가 없다 |
| 2 link_mismatch | B=C, 파일·폴더 ID 불일치, 기준 request_id가 null이 아님, 후보 Q 불일치, 요청·제안의 ID 또는 거리와 실제 설정 불일치 |
| 3 quality_failed | 어느 한쪽 품질 보고서가 없거나 pass가 아님 |
| 4 missing_metrics | 현재 두 품질이 pass인데 어느 한쪽 지표, profile, events 또는 기준 evidence·proposal이 없음 |
| 5 condition_mismatch | scenario 전체, source, random_seed, carla_version, git_commit, agent_version 중 하나라도 다름. 보고서에 다른 필드명을 표시 |
| 6 rule_mismatch | 두 지표·profile·사건·근거의 규칙이 hard_brake.v1과 다르거나 제안 정책이 early_brake.v1과 다름 |
| 7 trigger_mismatch | 발단 사건이 기준 events와 evidence에 정확히 한 건씩 존재하지 않거나 요청이 정책 결과와 다름 |
| 8 metric_mismatch | 사건 수와 지표 횟수가 다르거나 결과 파일의 run ID가 다른 실험을 가리킴 |

누락과 정상 0건은 구별한다. 같은 프레임 번호, 시작 시각, run ID 일치를 요구하지 않는다. 이전 단계에서 생성된 잘못된 형식의 파일은 invalid_record로 거부하고 정상 결과를 조작하지 않는다.

## 5. 판정하고 다음 행동을 기록한다

비교 가능할 때는 `hard_brake_delta = count(C) − count(B)`, `peak_decel_delta_mps2 = peak(C) − peak(B)`, `abs_stop_error_delta_m = abs(error(C)) − abs(error(B))`다. 최대 감속은 사건이 없는 주행도 포함하는 profile에서 가져온다.

| 우선순위 | 판정과 reason | 다음 행동 |
| --- | --- | --- |
| 후보 절대 정지 오차 > 0.5m | regressed / stop_error | discard |
| 후보 최종 속력 > 0.1m/s | regressed / not_stopped | discard |
| 횟수 차이 > 0 | regressed / more_hard_brakes | discard |
| 횟수 차이 < 0 | improved / fewer_hard_brakes | repeat |
| 나머지 | no_gain / unchanged | inspect |

회귀 조건이 여러 개면 모두 표 순서대로 failed_checks에 기록하고 첫 사유로 판정한다. improved와 no_gain은 빈 배열이다. evaluation.json이 상세 내역, comparison.json은 v1 요약이다. 한 결과가 다른 설정의 자동 배포를 유발하지 않는다. 비교 보고서용 시계열은 두 silver/R/frames.jsonl과 features.jsonl에서 읽는다. 그래프 자료가 없으면 그 패널에 자료 없음으로 표시한다.

## 6. 실험 기록을 다음 회차에 사용한다

- comparisons/Q/C/report.html에 출처, B → 사건 → Q → C, 제동 거리 산식, 두 주행의 속력·제동 상대 시간 그래프, 횟수·최대 감속·정지 오차·최종 속력 비교표, 판정과 근거, 다음 행동을 보여준다. 각 gold 보고서가 있으면 연결한다. 자료가 없는 비교도 누락 사유와 사용 가능한 필드로 보고서를 생성한다. 누락은 0으로 표시하지 않는다.
- `python -m flywheel summarize --root work/demo --out work/demo`는 같은 루트에 모인 요청과 완료 결과를 읽는다. Q별로 후보가 없으면 pending, 둘 이상이면 ambiguous로 따로 표시하고 중복 집계하지 않는다. 한 Q는 최대 한 표다. 매번 원본에서 리포트를 재생성한다.
- scenario 전체, source, carla_version, git_commit, agent_version, rule_version, policy_version, 구·신 거리 조합으로 묶는다. seed는 한 쌍 안에서 같아야 하지만 반복 그룹에서는 분리하지 않는다. 필수 키가 없는 제외 건은 별도 목록에 놓는다. 실제로 사용한 seed 목록과 수, 전체·유효·제외 쌍 수, improved 비율(분모는 유효 쌍), 횟수 차이 중앙값, 최악의 후보 절대 정지 오차를 표시한다. 분모 0이면 비율과 집계값은 N/A다.
- 유효한 실제 CARLA 쌍이 최소 3개이고 서로 다른 seed가 3개 이상이며 회귀 0건, 개선 비율 2/3 이상이면 review_candidate다. 유효 쌍 중 회귀가 있으면 reject가 우선이다. 나머지는 hold다. 합성 예제 한 쌍은 improved여도 hold다. 반복 횟수는 발표용 검토 기준이며 통계적 유의성이나 자동 채택을 뜻하지 않는다.

## 7. 완료 테스트

정상 예제는 1→0건, 최대 감속 4→2, 차이 −1건·−2m/s²·0m, improved와 repeat다. 같은 요청 재실행, 사건 우선순위 동점, 제동 근거 없음, 거리 상한, seed 변경, 품질 실패, 지표 부재, 후보 정지선 0.7m 초과, 최종 속력 0.2m/s, 동일 횟수와 동일 조건을 각각 검증한다. 정지 오차 0.5m와 최종 속력 0.1m/s는 경계 통과다. 합성·실제 혼합, 동일 Q의 후보 두 개, 유효 쌍 0개, 실제 출처로 구성한 테스트 더블의 3개 seed 판정도 자동화한다. 실제 실험과 테스트 더블 결과를 구별한다.
