"""In-memory sensor/physics doubles. No real-server assertions."""

from importlib.util import find_spec
from types import SimpleNamespace as NS
from unittest.mock import MagicMock, patch
from tempfile import TemporaryDirectory
from pathlib import Path
from queue import Empty
import unittest
from shared.core import BASE, read, rows
from .stage import run_simulation


@unittest.skipUnless(find_spec("cv2"), "vision dependencies required")
class SensorTests(unittest.TestCase):
    def exercise(self, missing):
        import cv2  # Initialize compiled bindings before patch.dict snapshots sys.modules.
        self.assertTrue(cv2.__version__)
        config = read(BASE / "fixtures/v1/baseline/raw/metadata.json")
        config["source"] = "carla"
        config["scenario"].update(spawn_z_m=0.3, frame_count=3, rgb_stride=1)
        api = MagicMock()
        client = api.Client.return_value
        client.get_server_version.return_value = (
            client.get_client_version.return_value
        ) = "0.9.16"
        world = client.get_world.return_value
        world.get_map.return_value.name = "Town03"
        world.get_settings.side_effect = [NS(old=True), NS()]
        world.get_blueprint_library.return_value.find.return_value.has_attribute.return_value = False
        camera, vehicle = MagicMock(), MagicMock()
        world.spawn_actor.side_effect = [vehicle, camera]
        vehicle.get_transform.return_value = NS(
            location=NS(x=5.0, y=1.0, z=0.3), rotation=NS(yaw=0.0)
        )
        vehicle.get_velocity.return_value.length.return_value = 4.0
        index = iter(range(200, 210))

        def tick(timeout):
            i = next(index)
            world.get_snapshot.return_value = NS(
                frame=i, timestamp=NS(elapsed_seconds=i / 10)
            )
            if i == 202:
                for j in [202, 200] if missing else [202, 200, 201]:
                    camera.listen.call_args.args[0](
                        NS(frame=j, raw_data=bytes([j, 0, 0, 255]), height=1, width=1)
                    )
            return i

        world.tick.side_effect = tick
        with TemporaryDirectory() as tmp, patch.dict("sys.modules", {"carla": api}):
            if missing:
                with self.assertRaises(Empty):
                    run_simulation(config, Path(tmp), timeout=0.02)
                self.assertFalse(list(Path(tmp).rglob("_READY")))
            else:
                folder = run_simulation(config, Path(tmp), timeout=0.02)
                self.assertEqual(
                    [
                        (x["frame_id"], x["simulation_timestamp"])
                        for x in rows(folder / "sensors.jsonl")
                    ],
                    [(202, 20.2), (200, 20.0), (201, 20.1)],
                )
                self.assertEqual(read(folder / "metadata.json")["first_frame_id"], 200)
        self.assertTrue(world.apply_settings.call_args.args[0].old)
        camera.destroy.assert_called_once()
        vehicle.destroy.assert_called_once()

    def test_reverse(self):
        self.exercise(False)

    def test_timeout(self):
        self.exercise(True)
