# 팀원 1 · Kafka 수집과 실시간 원본 보존

**발표 질문**은 “전송 도중 끊기거나 같은 주행이 두 번 도착하면 데이터가 어떻게 보존되는가?”이다. 변환 결과는 파일별 무결성 목록과 주행 단위 콘텐츠 식별값이다. 이 단계에서는 원본의 순서, 수치, 이미지 바이트를 바꾸지 않는다.

## Spark 구현 범위

archive 쿼리는 Kafka binary key/value와 좌표를 보존하고 Spark DataFrame으로 토픽·파티션별 수신량과 중복을 계산한다. 종료 시 PySpark로 archive의 실제 offset 목록과 저장 이력을 양방향 left_anti join해 누락·초과를 확인한다. 차이가 남으면 archived를 발행하지 않는다. 팀원 1이 공통 볼륨, Spark 실행 환경 및 Prometheus 수집 설정을 제공한다. [공통 실행·복구 규격](../docs/SPARK.md)을 따른다.

## 주행 중 · Kafka와 MinIO

- 첫 PR은 `compose.yaml`, `.env.example`, 초기화 스크립트와 헬스체크다. [공통 구현 규격](../docs/IMPLEMENTATION.md)의 주소와 [토픽 계약](../contracts/stream/README.md)을 적용한다. 개발 환경에서 Kafka KRaft, MinIO, PostgreSQL, Prometheus, Grafana를 한 번에 기동한다. DB 테이블과 대시보드 정의는 팀원 3이 관리한다.
- `python -m ingestion serve --root ROOT`는 Spark archive 쿼리로 carla.* 4종만 소비한다. 팀원 2와 독립적으로 수신하며 중간 전달 토픽은 추가하지 않는다. 시작부터 원본 key, value 바이트, 수신 UTC, topic, partition, offset을 보존한다. 내용이 같은 재전송도 수신 이력에는 남기고 정제용 논리 행은 중복 판정 키로 식별한다.
- 1초 trigger와 최대 입력 500건 설정으로 수신한다. 각 foreachBatch에서 수신 기록을 영속화하고 MinIO의 `archive/R/V/topic/partition/first-last.jsonl`로 묶어 업로드한다. 각 행은 key_b64, value_b64, received_at, topic, partition, offset이다. 묶음별 offset 범위와 해시를 저장한다. 재시작 시 같은 topic·partition·offset을 중복 저장하지 않는다. 비연속 범위에서는 실제 offset 목록으로 대조한다.
- 잘못된 스키마나 해시, 같은 키의 값 충돌은 원본과 사유를 격리하고 data.quality.events로 알린다. 같은 payload 재전송은 허용한다. R을 복원할 수 없는 불량 메시지는 전역 격리 로그에 남긴다. PNG 검증·복사는 별도 워커에서 처리한다.

## 종료 후 · 원본 마감

1. finished를 받아도 바로 닫지 않는다. 종료 카운터와 각 토픽 끝 offset을 대조하고 모든 원본 묶음의 저장을 확인한다. 늦게 온 센서 참조까지 검증한다. 마감 규칙은 스트림 계약을 따른다.
2. started.metadata를 metadata.json으로, telemetry·센서 참조는 v1으로 투영한다. 실제 도착한 다른 offset의 동일 행은 유지해 팀원 2가 중복률을 집계하도록 한다. 동일 offset의 재처리만 제거한다. 각 원본 토픽은 파티션 내 offset 순서를 보존한다. 별도 센서 이벤트는 v2 이력에만 둔다.
3. 아래 manifest 규칙으로 raw/R을 발행한다. 실제 기록한 파일 크기와 해시를 계산하며 예제의 고정 바이트 수를 요구하지 않는다. WORK_ROOT/archive/R/status.json에 run_id, vehicle_id, state, reason, telemetry_count, rgb_count, sensor_event_count, updated_at을 쓴다. 카운터는 실수신 고유 수, updated_at은 UTC, reason은 정상 시 null이다. 상태는 collecting, draining, incomplete, stalled, archived, failed, quarantined 중 하나다. _SUCCESS 생성 뒤에만 archived다. 중단·손상 시 _SUCCESS를 만들지 않는다.
4. 처리량, 지연, Spark 쿼리별 lag, 미저장 대기열 깊이, 중복·충돌·격리 수를 기록한다. 재시작 직전과 직후의 offset을 비교하고, 종료 메시지를 먼저 전달해도 마지막 이미지와 원본이 유실되지 않는지 테스트한다.

## 오프라인 파일 가져오기와 기존 인수 검사

공통 구현 규격은 docs/IMPLEMENTATION.md다. `ingestion/stage.py`의 `ingest(root, run_id, output_root) -> Path`가 입력 landing/R에서 출력 raw/R을 만들고 그 디렉터리를 반환한다. R은 run_id다. 팀원 2의 배치 재계산만 _SUCCESS를 기다린다.

현재 `python -m ingestion`은 입력 행 수만 출력한다. 아래는 구현 후 프로젝트 루트에서 실행할 명령이다.

```bash
python -m ingestion run --root work/inputs --run-id 11111111-1111-4111-8111-111111111111 --out work/output
python -m unittest ingestion.test_stage -v
python -m tools.acceptance ingestion
```

## 파일 모드 · 수신 파일과 참조 검증

1. 빈 _READY가 없으면 waiting으로 종료한다. metadata.json의 run_id와 폴더명이 달라도 안 된다. 허용 파일은 metadata.json, telemetry.jsonl, sensors.jsonl, 센서가 참조하는 rgb/숫자.png와 표식뿐이다.
2. 파일명에 대응하는 schema로 각 객체를 검증한다. 빈 줄, 잘린 JSON, 필수 필드 누락은 invalid_record다. JSONL 오류에는 파일명과 1부터 시작하는 줄 번호를 남긴다. 중복 행과 시간 순서는 유지한다. 개별 행의 run 불일치, 프레임 누락, 촬영 주기, object_key와 frame_id의 의미상 연결은 팀원 2가 처리한다.
3. 센서의 object_key를 run 폴더 기준으로 해석한다. 참조 파일 누락은 missing_object, 참조 없는 이미지나 예상 밖 파일은 unexpected_file, 경로 이탈은 unsafe_path다. 이미지마다 size_bytes와 SHA-256을 원본과 대조한다. 크기 차이는 size_mismatch, 크기가 같아도 해시가 다르면 hash_mismatch다. 여러 행이 같은 이미지를 참조해도 파일 목록에는 한 번만 넣는다.

## 공통 · manifest와 중복 판정

- 원본 JSON 3개와 이미지 전체를 바이너리 모드로 읽어 복사한다. 메모리에 모든 이미지 바이트를 모으지 않는다. 파일별 path, size_bytes, 소문자 sha256을 계산하고 POSIX 상대 경로의 문자열 오름차순으로 정렬한다. 표식과 manifest 자체는 제외한다.
- `total_bytes`는 실제 파일 크기의 합이다. 각 항목의 `path + TAB + 십진수 크기 + TAB + sha256 + LF`를 공백 없이 이어 UTF-8로 인코딩한다. 마지막 LF까지 SHA-256을 계산해 content_sha256에 쓴다. metadata를 포함하므로 서로 다른 run 간 내용 유사도 비교에는 쓰지 않는다.
- 기존 raw/R이 있으면 기존 파일도 다시 해시해 manifest와 대조한다. 기존 파일이 손상됐으면 stored_corrupt로 중단한다. 같은 ID와 동일 내용이면 reused, 다른 내용이면 run_conflict다. 임시 복사본을 재검증하고 manifest.json과 빈 _SUCCESS를 작성한 뒤 공개한다. _READY는 복사하지 않는다.

## 복구·관측·인수 조건

- 계약 위반은 output_root/quarantine/R/시도UUID/error.json에 run_id, reason, file, line, detail을 남긴다. 해당 없는 값은 null이다. 안전한 입력만 같은 폴더의 payload/에 보존한다. 기존 raw는 손대지 않는다. 단순 미완료는 격리하지 않는다.
- 일시적 읽기·쓰기 실패만 최초 시도 포함 3회까지 재시도한다. 대기 시간은 0.1초, 0.2초다. 권한 오류와 계약 위반은 즉시 종료한다. 구조화 로그에 run_id, status, bytes, elapsed_ms, attempts, reason을 남긴다.
- **정답**은 기준 8파일 6,698바이트, 변경 8파일 6,788바이트다. 기준 content_sha256은 37bf2473으로 시작한다. ZIP의 fixtures/extensions/v1/baseline/raw/manifest.json과 전체 대조한다.
- **테스트**는 동일 입력 두 번, 정상 JSON의 속력만 바꾼 같은 run, PNG 한 바이트 변조, 복사 중 첫 실패 후 복구, 모든 재시도 실패, _READY 제거를 포함한다. 미완료 raw가 다음 단계에 보이면 실패다.
