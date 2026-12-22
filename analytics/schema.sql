-- 여러 번 실행해도 안전하다. 화면에 쓰는 값만 타입 열로 꺼내고 전체 메시지는 value에 둔다.
CREATE TABLE IF NOT EXISTS run_status (
    run_id uuid, vehicle_id text, state text NOT NULL, reason text, source text, scenario text,
    started_at timestamptz, value jsonb NOT NULL, received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (run_id, vehicle_id));
CREATE TABLE IF NOT EXISTS live_frames (
    run_id uuid, vehicle_id text, frame_id bigint, revision int NOT NULL, produced_at timestamptz NOT NULL,
    elapsed_s float8, speed_mps float8, brake float8, accel_mps2 float8, remaining_m float8,
    speed_mean_5s_mps float8, peak_decel_5s_mps2 float8, rgb_status text, rgb_url text,
    value jsonb NOT NULL, received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (run_id, vehicle_id, frame_id));
CREATE TABLE IF NOT EXISTS live_events (
    run_id uuid, vehicle_id text, rule_version text, event_id text, revision int NOT NULL, state text NOT NULL,
    start_frame_id bigint, end_frame_id bigint, observed_frame_id bigint, peak_decel_mps2 float8,
    alerted_at timestamptz NOT NULL DEFAULT clock_timestamp(), value jsonb NOT NULL,
    received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (run_id, vehicle_id, rule_version, event_id));
-- frame_id가 없는 경고는 -1로 저장한다.
CREATE TABLE IF NOT EXISTS quality_alerts (
    run_id uuid, vehicle_id text, source_topic text, frame_id bigint, code text, detail text,
    value jsonb NOT NULL, received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (run_id, vehicle_id, source_topic, frame_id, code));
-- 두 토픽의 도착 순서와 무관하게 최초 시각끼리 짝짓는다.
CREATE TABLE IF NOT EXISTS frame_latency (
    run_id uuid, vehicle_id text, frame_id bigint, produced_at timestamptz, stored_at timestamptz,
    PRIMARY KEY (run_id, vehicle_id, frame_id));
CREATE TABLE IF NOT EXISTS run_results (
    run_id uuid PRIMARY KEY, verdict text NOT NULL, hard_brake_count int, peak_decel_mps2 float8,
    stop_error_m float8, final_speed_mps float8, updated_at timestamptz NOT NULL DEFAULT clock_timestamp());

-- Written by flywheel once a run is finalized or excluded.
CREATE TABLE IF NOT EXISTS experiments (
    run_id uuid PRIMARY KEY, state text NOT NULL, reason text, request_id uuid, baseline_run_id uuid,
    old_distance_m double precision, new_distance_m double precision, decision text,
    hard_brake_delta integer, updated_at timestamptz NOT NULL DEFAULT now());
