#!/bin/sh
set -eu
cd "$(dirname "$0")"
[ -f input.mp4 ] || curl -fL https://media.githubusercontent.com/media/carla-simulator/carla/0.9.16/PythonAPI/examples/nvidia/cosmos/client/example_data/artifacts/rgb.mp4 -o input.mp4
[ -f yolox.onnx ] || curl -fL https://media.githubusercontent.com/media/opencv/opencv_zoo/main/models/object_detection_yolox/object_detection_yolox_2022nov.onnx -o yolox.onnx
shasum -a 256 -c sha256.txt
