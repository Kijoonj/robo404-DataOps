"""A single synchronous runner owns world ticks. Observations precede control."""

from contextlib import contextmanager
import math, queue, random, subprocess
from shared.core import BASE, require


class StopAgent:
    def __init__(self, meta):
        self.threshold = meta["brake_start_distance_m"]
        self.initial = meta["scenario"]["initial_speed_mps"]
        self.command = 0.0

    def decide(self, remaining):
        if remaining <= self.threshold + 1e-9:
            self.command = min(1.0, self.initial**2 / (10 * self.threshold))
        return dict(brake=self.command, throttle=0.0, steer=0.0)


def direction(cfg):
    theta = math.radians(cfg["spawn_yaw_deg"])
    return math.cos(theta), math.sin(theta)


def synthetic(meta):
    s = meta["scenario"]
    dt = s["fixed_delta_seconds"]
    dx, dy = direction(s)
    distance = 0.0
    speed = s["initial_speed_mps"]
    start = meta["first_frame_id"]
    image = (BASE / "fixtures/v1/baseline/raw/rgb/100.png").read_bytes()
    command = yield
    for j in range(s["frame_count"]):
        f = start + j
        obs = dict(
            frame_id=f,
            simulation_timestamp=round(j * dt, 9),
            x_m=s["spawn_x_m"] + dx * distance,
            y_m=s["spawn_y_m"] + dy * distance,
            z_m=s["spawn_z_m"],
            yaw_deg=s["spawn_yaw_deg"],
            speed_mps=speed,
        )
        command = yield obs, [(f, image)] if j % s["rgb_stride"] == 0 else []
        a = command["brake"] * 5
        h = min(dt, speed / a) if a else dt
        distance += speed * h - a * h * h / 2
        speed = max(0.0, speed - a * dt)


@contextmanager
def carla_world(meta, host, port, timeout):
    import carla
    import cv2, numpy as np

    cfg = meta["scenario"]
    require(any(cfg["spawn_" + axis + "_m"] != 0 for axis in "xyz"), "unverified_spawn")
    client = carla.Client(host, port)
    client.set_timeout(timeout)
    require(
        client.get_server_version().startswith("0.9.16")
        and client.get_client_version().startswith("0.9.16"),
        "version_mismatch",
    )
    meta.update(
        carla_version=client.get_server_version(),
        git_commit=subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=BASE, text=True
        ).strip(),
    )
    w = client.get_world()
    if w.get_map().name.split("/")[-1] != cfg["map"]:
        w = client.load_world(cfg["map"])
    old, weather = w.get_settings(), w.get_weather()
    vehicle = camera = None
    q = queue.Queue(64)
    try:
        opts = w.get_settings()
        opts.synchronous_mode = True
        opts.fixed_delta_seconds = cfg["fixed_delta_seconds"]
        opts.no_rendering_mode = False
        w.apply_settings(opts)
        w.set_weather(getattr(carla.WeatherParameters, cfg["weather"]))
        rng = random.Random(meta["random_seed"])
        if hasattr(w, "set_pedestrians_seed"):
            w.set_pedestrians_seed(meta["random_seed"])
        bp = w.get_blueprint_library().find(cfg["vehicle_blueprint"])
        if bp.has_attribute("color"):
            bp.set_attribute(
                "color", rng.choice(bp.get_attribute("color").recommended_values)
            )
        origin = carla.Location(**{axis: cfg["spawn_" + axis + "_m"] for axis in "xyz"})
        vehicle = w.spawn_actor(
            bp, carla.Transform(origin, carla.Rotation(yaw=cfg["spawn_yaw_deg"]))
        )
        cam = w.get_blueprint_library().find("sensor.camera.rgb")
        cam.set_attribute("sensor_tick", "0.0")
        camera = w.spawn_actor(
            cam, carla.Transform(carla.Location(x=1.5, z=1.6)), attach_to=vehicle
        )
        camera.listen(q.put)
        dx, dy = direction(cfg)
        v = cfg["initial_speed_mps"]
        vehicle.set_target_velocity(carla.Vector3D(dx * v, dy * v, 0.0))

        def frames():
            command = yield
            pending = {}
            first = None

            def images(wait):
                while wait or not q.empty():
                    image = q.get(timeout=timeout)
                    if image.frame in pending:
                        data = np.frombuffer(image.raw_data, np.uint8).reshape(
                            image.height, image.width, 4
                        )
                        ok, png = cv2.imencode(".png", data[:, :, :3])
                        require(ok, "image_encode_failed")
                        del pending[image.frame]
                        yield image.frame, png.tobytes()
                    if not pending:
                        break

            for j in range(cfg["frame_count"]):
                f = w.tick(timeout)
                snap = w.get_snapshot()
                require(f == snap.frame, "concurrent_tick")
                if first is None:
                    first = f
                require(f == first + j, "frame_gap")
                if not j % cfg["rgb_stride"]:
                    pending[f] = True
                t = vehicle.get_transform()
                obs = dict(
                    frame_id=f,
                    simulation_timestamp=snap.timestamp.elapsed_seconds,
                    x_m=t.location.x,
                    y_m=t.location.y,
                    z_m=t.location.z,
                    yaw_deg=t.rotation.yaw,
                    speed_mps=vehicle.get_velocity().length(),
                )
                command = yield obs, list(images(False))
                vehicle.apply_control(carla.VehicleControl(**command))
            # GPU sensors can trail physics by several frames. Drain without including warm-down ticks.
            for _ in range(3):
                if not pending:
                    break
                w.tick(timeout)
                yield None, list(images(False))
            if pending:
                yield None, list(images(True))

        yield frames()
    finally:
        try:
            if camera:
                try:
                    camera.stop()
                finally:
                    camera.destroy()
        finally:
            try:
                if vehicle:
                    vehicle.destroy()
            finally:
                w.apply_settings(old)
                w.set_weather(weather)
