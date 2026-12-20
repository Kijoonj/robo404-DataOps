# CARLA 담당 · 제어 명령과 관측을 분리해 재현하기

**발표 질문**은 “한 가지 설정만 바꿨다는 사실을 어떻게 증명하는가?”이다. 실험 설정과 주행 원본을 책임진다. 다른 네 팀원은 CARLA에 접속하지 않는다. docs/IMPLEMENTATION.md의 입출력·오류 규칙을 따른다.

## Spark 구현 범위

CARLA 담당은 Spark 세션 없이 원본을 발행한다. 통합 전에 Mock 출력을 Spark 입력과 대조한다. 팀원 1과 함께 60초 이상 20Hz의 부하 입력을 준비하고 최초 발행 UTC, 고유 프레임 수와 종료 건수를 기록한다. 대량 재생 시에도 실험별 run_id를 분리한다. [공통 실행·복구 규격](../docs/SPARK.md)을 따른다.

## 주행 중 · 발행자

먼저 [스트림 계약](../contracts/stream/README.md)을 구현한다. 실시간 진입점은 `python -m simulation stream --config CONFIG`다. 설정은 기존 v1 metadata 형식이다. 외부 저장소가 준비되기 전에는 `python -m mock_producer --rate 20`으로 같은 메시지 모양을 확인한다.

1. 새 run UUID와 실제 첫 프레임을 정한다. started.metadata에 고정한 설정을 담고 발행 확인 후 매 tick마다 carla.telemetry로 보낸다. 관측과 다음 제어 명령을 같은 행으로 만든다. produced_at은 최초 발행 UTC다. 설정된 tick 주기는 메시지 발행 속도와 별개다.
2. 카메라 콜백은 측정 프레임을 붙여 별도 작업 큐로 전달한다. PNG 업로드와 해시 확인이 끝나면 carla.sensor.metadata만 발행한다. 이미지 전송 때문에 다음 telemetry 발행을 기다리지 않는다. 큐는 이미지 64개, 원본 메시지 2,048개를 초기 한도로 한다. 포화 시 디스크에 대기열을 보존하고 Runner만 다음 tick을 일시 정지한다. 보존할 수 없으면 중단 사유를 기록한다.
3. Kafka 전송은 확인 응답을 받고 같은 키로 재시도한다. 발행 대기열이 비고 모든 업로드가 완료된 뒤에만 실제 고유 발행 건수를 담은 finished를 보낸다. 예외 시 failed와 사유를 기록한다. 브로커 장애로 알리지 못한 실패도 복구 후 재전송한다. 센서 이벤트는 확장용이며 초기 sensor_event_count는 0이다.
4. 구현할 `python -m mock_producer --sink kafka --rate 20`은 동일한 소스의 PNG를 MinIO에 먼저 적재하고 JSON value만 지정 토픽으로 전송한다. 현재 제공한 표준 출력 모드를 유지한다. 미리 생성한 후보 예제는 과거 입력 확인에만 쓰고 임의의 거리 변경 검증에는 아래 운동식이나 실제 CARLA를 쓴다.

## 재실험과 오프라인 호환

- 현재 `python -m simulation`은 요청 미리보기다. `run_simulation(config: dict, output_root: Path) -> Path`는 구현 후 landing/R 경로를 반환한다. config는 v1 metadata 형식의 설정 스냅샷을 사용한다. run_id, first_frame_id, started_at_utc는 실행 시 새로 채운다. 기준은 request_id=null이다.
- 구현 후 오프라인 기준 실행은 `python -m simulation run --config fixtures/v1/baseline/raw/metadata.json --out work/demo`다. source=synthetic이면 아래 가짜 World만 사용한다. source=carla이면 운영자가 확인한 실제 스폰 좌표와 설정, 설치된 CARLA 0.9.16 서버가 필요하다. host 기본값은 127.0.0.1, port는 2000, timeout은 10초다. 각 값은 CLI에서 바꿀 수 있게 한다.
- 구현 후 재실행은 `python -m simulation replay --root work/demo --request-id Q --out work/demo`다. requests/Q의 replay_request.json과 proposal.json에서 기준 B와 제동 거리를 확인한다. raw/B/metadata.json의 설정 전체를 복제한다. 기준 Agent 버전을 유지하고 brake_start_distance_m만 변경한다. Q와 새로운 run ID, 실제 시작 시각·프레임을 연결한다. 운영 시 --publish 옵션으로 새 주행을 Kafka에 전송하고 Q와 run ID 대응을 영속화한다. 같은 Q를 받으면 기존 실행 ID와 상태를 반환한다. 오프라인 모드에서는 동일 Q의 완료된 landing 경로를 반환한다. 이전 시도가 미완료이면 남은 파일을 새 run에 섞지 않는다.

## 제어와 데이터 변환

1. Runner만 월드를 진행한다. 시작 전 맵, 날씨, 고정 주기, seed와 동기 모드를 설정한다. 한 차량과 전방 RGB 한 개를 사용한다. Agent는 현재 관측에서 다음 제어를 계산하고, Collector는 관측과 해당 명령을 같은 행에 남긴다.
2. 첫 관측은 초기 속력으로 진입한 시점이다. 위치는 월드 미터 좌표, 속력은 속도 벡터의 유클리드 길이, yaw는 도 단위다. 물리 시각은 월드의 경과 초를 쓴다. 실제 입력이 없는 값을 임의의 0으로 보충하지 않는다.
3. 오프라인 World는 직선 운동을 사용한다. 초기 속력 v0, 목표 거리 L, 설정 거리 d에 대해 진행량 0에서 시작한다. 남은 거리가 d 이하가 되는 최초 tick부터 제동을 유지한다. 요청 감속 크기 a=min(5, v0²/(2d)), brake=a/5, 조향과 throttle은 0이다. 제동 전에는 a와 brake가 0이다. 고정 시간 dt 동안 h=min(dt, v/a)로 전진하고 진행량을 v×h−a×h²/2만큼 늘린다. a=0일 때 h=dt다. 다음 속력은 max(0, v−a×dt)다. 진행량을 시작 yaw 방향으로 투영해 월드 위치를 만든다. 정지 후에도 N행까지 기록한다. 내부 계산 오차를 고려해 거리 경계는 1e−9m까지 허용한다.
4. 이 규칙에서 설정 d만 2→4m로 변경해도 같은 Agent의 출력 brake가 0.8→0.4로 바뀐다. 합성 결과에서 제동 시점만의 독립적인 인과 효과를 주장하지 않는다. 실서버는 같은 제어 정책을 적용하고 물리 결과는 관측한 그대로 쓴다. 합성 운동식으로 실측치를 덮어쓰지 않는다.
5. 촬영 예정 프레임은 첫 F에서 시작해 매 rgb_stride tick이다. 센서의 측정 프레임으로 조인하고 rgb/{frame_id}.png의 바이트 크기와 SHA-256을 기록한다. 합성 데이터는 제공된 테스트 PNG 한 개를 재사용해도 된다. 실서버는 실제 RGB를 이용한다. 오프라인 파일 모드에서만 기록 종료 후 _READY를 생성한다.
6. 실서버 실행은 실제 코드 SHA와 버전을 기록한다. 0으로 채운 예제 Git SHA나 합성 스폰 좌표를 실제 설정으로 사용하지 않는다. 통신 중단이나 센서 대기 시간 초과 시 완료 표식을 만들지 않는다. finally에서 차량과 센서를 정리하고 월드 설정을 복원한다.

## 인수 조건

주행 Agent 교체 후 같은 수집 계약을 유지한다. 가짜 World에서 기본 21행, 사진 5장, 기준 첫 제동 0.5초와 변경 첫 제동 0초를 재현한다. 기준과 후보의 UUID는 달라야 한다. 같은 요청 중복 수신, 센서 역순 도착, 중단 시 표식 부재와 자원 정리를 테스트한다. 실시간 검사에서는 RGB 업로드를 1초 지연시켜도 뒤의 telemetry가 먼저 도착하고, 이미지를 읽을 수 있는 시점 이후에만 참조가 발행되어야 한다. 실서버 확인 범위는 따로 기록한다.
