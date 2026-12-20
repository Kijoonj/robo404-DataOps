# 팀원 3 · 실시간 급제동 경보와 확정 분석

**발표 질문**은 “급제동 1건을 어떤 프레임과 이미지로 설명할 수 있는가?”이다. 속력 변화에서 사건을 검출하고, 그 직전에 내려진 명령과 남은 거리를 함께 보여준다. 제동이 늦었다는 가설을 검토할 증거까지 제공한다. 설정을 고르는 일은 팀원 4가 맡는다.

## Spark 구현 범위

events는 마이크로 배치 사이에 열린 구간을 유지한다. serving은 foreachBatch에서 논리 키별 최신 revision을 뽑고 PostgreSQL에 멱등 upsert한다. 지연 계산용 telemetry는 최초 시각만 보관한다. 배치에서는 Spark SQL의 연속 구간 그룹화와 집계로 확정 사건을 만들고 잠정 목록과 full outer join한다. 팀원 3은 PostgreSQL 주행 화면과 Prometheus 운영 화면을 각각 Grafana로 제공한다. [공통 실행·복구 규격](../docs/SPARK.md)을 따른다.

## 주행 중 · 잠정 사건과 라이브 화면

`python -m analytics serve --root ROOT`에서 사건 검출기와 DB 저장기를 각각 Spark events와 serving 쿼리로 실행한다. 검출기는 lifecycle, driving.features와 선택적인 sensor.events를 읽는다. DB 저장기는 lifecycle, telemetry, driving.features, driving.events, data.quality.events를 구독한다. 두 소비자의 처리 속도가 서로를 막지 않게 한다.

1. K별로 이전 프레임과 진행 중인 구간을 기억한다. 새 frame_id만 검출기에 넣고 이미지 revision은 화면의 해당 행만 갱신한다. 프레임 단절, null, 임계 이탈에서 이전 구간을 닫는다. 구간을 시작할 때 제동 근거를 보관한다.
2. 아래 hard_brake.v1 조건에 처음 도달한 tick에 open을 한 번 발행한다. 시작 ID는 누적이 시작된 s다. end_frame_id는 null, observed_frame_id는 검출 tick, peak는 지금까지의 감속 최댓값이다. 구간이 끝나면 같은 ID로 closed를 내고 종료 ID와 최종 peak를 기록한다. closed의 observed_frame_id는 구간 종료를 확인한 프레임이고 confirmed와 retracted에는 직전 상태의 observed_frame_id를 유지한다. 마지막 tick까지 지속되면 마지막 frame_id로 닫는다. lifecycle 종료가 먼저 와도 뒤늦은 특징을 버리지 않는다.
3. 정상 예제는 106번 시작, 108번에서 조건 충족, 116번에서 115번까지의 사건 종료다. dt=0.1일 때 워터마크 지연으로 108번 특징은 원본 110번 수신 시 발행할 수 있다. 120번 종료 전에 open이 보여야 한다. 실제 알림 시각은 별도 UTC로 기록한다.
4. DB의 live_frames 기본 키는 run_id, vehicle_id, frame_id다. live_events는 run_id, vehicle_id, rule_version, event_id다. run_status는 run_id, vehicle_id를 쓴다. quality_alerts는 원본 토픽과 프레임, 코드까지 포함한다. nullable 프레임은 키 생성 시 −1을 사용한다. 각 행에는 value JSONB와 수신 UTC를 두고 화면에 필요한 속력·제동·가속도·상태·시각은 타입이 있는 열로 노출한다. revision이 더 높을 때만 갱신한다.
5. Grafana는 실행·차량 선택, 실시간 속력·제동·가속도와 5초 지표, live 사건과 품질 경고, 이미지 상태, 처리 지연·lag를 표시한다. 실시간 축은 벽시계, 사건 상세는 시뮬레이션 경과 시간이다. 사진은 MinIO의 권한을 제한한 조회 경로로 연다. DB 마이그레이션과 대시보드 JSON, provisioning 파일은 analytics/에 둔다.

G2의 `ROOT/live/R/features.done`이 생기면 driving.features 파티션별 끝 offset을 기록한다. 그 지점까지 소비하고 미종료 구간을 닫아 Kafka 전송 확인 후 `ROOT/live/R/events.done`을 쓴다. live 사건 ID와 마지막 revision을 영속 보관해 DB 저장기 지연과 무관하게 대조한다. `python -m analytics retract --root ROOT --run-id R`는 실패한 run에 대해 추가 잠정 경보를 막고 기존 경보를 철회한다.

## 종료 후 · 확정 및 정정

- quality=pass인 원본으로 아래 분석을 다시 수행한다. 실시간 사건과 확정 사건의 ID 합집합을 대조한다. 확정 목록에 있으면 confirmed로 최종 구간을 덮어쓰고 실시간에만 있으면 retracted로 표시한다. 실시간에서 놓친 사건도 confirmed로 추가한다. 미완료·실패 시 확정하지 않으며 품질 실패와 중단은 기존 잠정 사건을 철회한다.
- 이벤트 revision은 open 0, closed 1, confirmed 또는 retracted 2로 고정한다. 종료 보정 후 늦은 잠정 이벤트가 확정 상태를 되돌리지 못하게 한다. 최종 처리 시에는 검출기 입력을 마감한 뒤 대조하고, 마감된 run의 신규 잠정 사건은 무시한다. observed_frame_id는 잠정 검출 때 본 프레임을 유지하고 배치에서만 발견했다면 해당 사건 끝 프레임이다.
- 합격 조건은 주행 중 경보 1건, 종료 후 같은 행의 confirmed 전환, 후보 0건, 중복·센서 지연에도 중복 경보 0건이다. 종료 메시지 역전과 소비자 재시작도 테스트한다.

## 배치 함수와 오프라인 보고서

docs/IMPLEMENTATION.md를 따른다. `analytics/stage.py`의 `analyze(root, run_id, output_root) -> Path`가 gold/R 폴더를 반환한다. silver/R/quality.json을 가장 먼저 확인한다. fail이면 프레임을 열지 않고 quality_failed로 종료한다. pass면 frames.jsonl과 features.jsonl을 run_id, frame_id로 1:1 조인한다. 키 중복·누락·다른 run은 invalid_join으로 거부한다. raw/R/metadata.json에서 dt를 읽고 이미지는 raw/R 아래에서만 조회한다.

현재 `python -m analytics`는 최소 가속도만 확인한다. 구현 후 실행한다.

```bash
python -m analytics run --root work/inputs --run-id 11111111-1111-4111-8111-111111111111 --out work/output
python -m unittest analytics.test_stage -v
python -m tools.acceptance analytics
```

## 변환 1 · 프레임에서 사건으로

- 정렬된 가속도 중 −3.0m/s² 이하인 최대 연속 구간을 찾는다. null, 임계 초과, 프레임 단절에서 구간을 닫는다. 마지막 행도 처리한다. `개수 × dt >= 0.3 − 1e-9`일 때만 한 건이다. 구간 사이의 공백을 합치지 않는다.
- 시작 s, 끝 e는 차분이 기록된 프레임 양끝을 포함한다. events.jsonl에는 시간순으로 `hard_brake-{s}`, rule_version=hard_brake.v1, 시작·종료 ID와 peak_decel_mps2=−min(구간 가속도)를 쓴다. brake 값은 검출 요건이 아니다.
- metrics.json에는 사건 개수, 마지막 속력, 마지막 remaining_m의 음수인 stop_error_m를 기록한다. 양수는 정지선 초과다. 사건이 없어도 metrics와 profile을 쓰고 events와 evidence는 0바이트로 만든다.

## 변환 2 · 사건과 명령 연결

각 사건에 같은 run, rule_version, event_id인 evidence.jsonl 한 행을 생성한다.

| 열 | 산출 방법 |
| --- | --- |
| duration_s | (e−s+1)×dt |
| entry_speed_mps | s−1의 속력 |
| speed_drop_mps | s−1 속력에서 e 속력을 뺀 값 |
| brake_frame_id | s−1에서 brake_on이면 그 행까지 끊기지 않은 on 구간의 첫 onset b. 아니면 null |
| brake_speed_mps, brake_remaining_m | b의 속력과 잔여 거리. b가 없으면 둘 다 null |
| required_decel_mps2 | b에서 속력²/(2×잔여 거리). b가 없거나 잔여 거리가 0 이하면 null |
| window_start, window_end | s−floor(1/dt+1e-9)와 e+floor(1/dt+1e-9)를 실제 프레임 범위로 제한 |
| rgb_frames | 위 구간 양끝을 포함해 rgb_key가 있는 프레임 ID를 오름차순으로 기록 |

required_decel_mps2는 남은 거리 안에 등감속으로 정지한다는 가정의 추정치다. 반응 지연, 경사, 마찰은 반영하지 않는다. 관측된 최대 감속과 분리해서 표시한다. 제동 명령이 없는 사건도 분석 대상에 남긴다.

## 변환 3 · 주행 요약과 증거 화면

- profile.json에는 전체 구간의 peak_decel_mps2=max(0, −min(유효 가속도)), peak_abs_jerk_mps3=유효 jerk 절댓값 최댓값(없으면 null), 최초 onset의 first_brake_s와 first_brake_remaining_m(없으면 둘 다 null), hard_brake_s=모든 유효 사건 지속시간 합을 쓴다.
- report.html에 출처, run ID, 품질, 사건 수, 정지 오차, 마지막 속력을 표시한다. 가로축은 상대 시간이다. 속력·brake·가속도는 단위별 축으로 분리하고 −3 기준선과 사건 구간, 제동 시작점을 표시한다. 사건을 선택하면 위 근거와 전후 1초의 이미지를 실제 프레임 번호로 탐색한다.
- 사진 링크는 report.html 기준 상대 경로로 생성한다. 원본과 보고서의 상대 배치를 유지하면 오프라인에서 열려야 한다. 비촬영은 “촬영 없음”, 사건 0건은 “급제동 없음”으로 표시한다. 합성 데이터의 1×1 PNG는 테스트 이미지로 표시한다. 입력 문자열은 HTML에 안전하게 삽입한다.

## 인수 테스트

- 기준은 106–115번 10개 차분, 1.0초, 진입 4m/s, 감속 크기 4m/s²다. 명령은 105번, 잔여 2m, 필요 감속 4m/s²다. 창은 100–120, 이미지는 100·105·110·115·120이다.
- 변경은 0건, 최대 감속 2, 첫 제동 거리 4m다. 관측된 최대 절대 jerk는 기준 40, 변경 0이다. 변경 첫 tick 이전의 가속도는 측정하지 않았으므로 실제 jerk가 항상 0이었다고 해석하지 않는다.
- −3 정확히 2틱과 3틱, 끝까지 이어지는 사건, 한 틱 간격의 두 사건, 명령 없는 감속, 0 이하 잔여 거리, 품질 실패와 빈 이벤트 화면을 자동 테스트한다. 두 HTML을 실제로 열어 선택·축·이미지 경로를 확인한다.
