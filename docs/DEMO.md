# 발표 리허설 · 주행이 끝나기 전에 경보가 뜨는가?

첫 화면에는 CARLA 또는 Mock, 실시간 대시보드, 종료 후 비교 보고서를 나란히 둔다. 아래 숫자는 합성 입력의 기대값이다. 실제 측정값과 구분한다.

## 통합 테스트용 Mock 입력

```bash
python -m mock_producer --rate 2
python -m mock_producer --scenario candidate --fast
python -m mock_producer --fault late --fast
python -m mock_producer --fault delay-rgb --fast
```

처음 명령은 0.5초마다 한 프레임을 보여준다. JSONL 행 수와 프레임 수는 다르다. 이미지 참조가 있는 tick은 메시지가 2개다. 정적 예제의 produced_at은 비교용 고정 시각이라 실제 지연 측정에 사용하지 않는다.

| 순서 | 재현할 장면 | 통과 기준 |
|---|---|---|
| 1 | 시작과 동시에 원본 저장과 변환을 병행 | finished 전에 첫 특징이 DB에 보임 |
| 2 | 105번 제동 명령, 106번부터 감속 | 속력 4m/s, 잔여 2m, 106번 가속도 −4m/s² |
| 3 | 108번에서 연속 감속 0.3초 충족 | hard_brake-106이 open. 116번에서 106–115번 구간이 closed |
| 4 | 원본 보관 완료 후 재계산 | 동일 사건 한 건이 confirmed. 기준 정지 오차 0m |
| 5 | 제동 위치 제안과 재실행 | 필요 감속 4²/(2×2)=4, 목표 감속 2일 때 제안 거리 4m |
| 6 | 후보 결과와 비교 | 횟수 1→0, 최대 감속 4→2, 두 정지 오차 0m, 단일 improved·합성 그룹 hold |

## 처리기 구현 후 오프라인 연결 검사

```bash
python -m mock_producer --rate 2 | python -m processing stream-test --root work/local | python -m analytics stream-test --root work/local
python -m analytics stream-test --root work/check < fixtures/stream/v2/baseline-features.jsonl
```

첫 명령은 입력 종료 전에 open 메시지가 보여야 한다. 두 번째는 팀원 2의 구현과 독립적으로 같은 사건을 검출해야 한다. 실시간 명령과 파일 계약 시험은 각각 통과해야 한다.

## 통합 구현 후 실행 순서

아래 명령은 각 담당자의 구현 목표다. 현재 배포본은 Compose와 Kafka 어댑터를 포함하지 않는다. [Spark 실행 설정](SPARK.md)에 따라 각 서비스 셸에 Kafka 커넥터와 KAFKA_BOOTSTRAP_SERVERS를 지정한다. 같은 작업 루트를 사용하며 미리 만든 silver와 gold를 넣지 않는다. 서비스는 별도 터미널에서 각각 시작한다.

```bash
docker compose up -d
python -m ingestion serve --root work/demo
python -m processing serve --root work/demo
python -m analytics serve --root work/demo
python -m flywheel serve --root work/demo
```

1. 헬스체크와 구독 준비 후 `python -m mock_producer --sink kafka --scenario baseline --rate 2`로 천천히 실행한다. Grafana에서 최초 경보가 종료보다 이른지 확인한다. 행 21개를 20Hz로 보내면 약 1초라 화면 갱신보다 짧을 수 있다.
2. G4가 최종화한 기준 run B의 gold/B/report.html과 requests/Q/proposal.json을 연다. `python -m simulation replay --root work/demo --request-id Q --out work/demo --publish`에서 Q를 실제 UUID로 바꾼다. 같은 요청을 두 번 보내도 후보 C는 하나여야 한다.
3. 비교 보고서는 comparisons/Q/C/report.html, 반복 결과는 reports/regression.html이다. 실제 CARLA는 실측 기준과 후보를 같은 환경·버전·seed로 실행한다. 합성과 실측을 섞으면 비교에서 제외한다.

## 장애 시연

| 입력 | 실시간 관찰 | 종료 후 기대 결과 |
|---|---|---|
| duplicate | 107번 재전송. 경고만 추가 | 고유 21행, 급제동 한 건 |
| reorder | 108번 다음 107번 도착 | 워터마크 내 정렬, 정상과 동일 |
| late | 114번 이후 107번 도착 | gap·late 후 원본에서 21행 복구. 시작 프레임이 달라졌다면 잠정 사건을 철회하고 정확한 ID로 확정 |
| drop | 107번 미발행 | 20행 도착, 계획 대비 1행 누락. quality fail, 경보 철회, 제안 없음 |
| delay-rgb | 105번 사진이 114번에 도착 | 화면은 pending → missing → available, 가속도와 사건 수 불변 |
| failed | 중단 사유 표시 | 정상 종료와 구별, 평가 제외 |
| 후보 정지선 0.7m 초과 | 급제동 0건 | regressed. 횟수만으로 채택하지 않음 |

추가로 Spark 쿼리를 강제 종료한 뒤 같은 체크포인트에서 복구해 동일 사건이 중복 생성되지 않는지 확인한다. 부하 실험은 60초 이상 연속 입력을 별도 생성해 원본 발행률, p95, lag와 실패 수를 기록한다. 짧은 합성 예제로 부하 검증을 대체하지 않는다.
