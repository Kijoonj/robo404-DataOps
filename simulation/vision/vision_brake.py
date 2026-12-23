"""Offline demonstration only. It does not drive a vehicle or feed the production topics."""
from pathlib import Path
import argparse
import csv
import cv2
import numpy as np
from .yolox import YoloX

HERE = Path(__file__).resolve().parent

def decode_carla(image):
    """Convert carla.Image's BGRA bytes to RGB and keep its simulation frame ID."""
    raw = np.frombuffer(image.raw_data, dtype=np.uint8)
    bgra = raw.reshape(image.height, image.width, 4)
    rgb = cv2.cvtColor(bgra, cv2.COLOR_BGRA2RGB)
    return image.frame, rgb

def connect_camera(camera, queue):
    """Optional CARLA callback. The offline demo uses VideoCapture instead."""
    camera.listen(lambda image: queue.put(decode_carla(image)))

def detect_cars(model, rgb):
    h, w = rgb.shape[:2]
    ratio = min(640 / w, 640 / h)
    small = cv2.resize(rgb, (int(w * ratio), int(h * ratio)))
    padded = np.full((640, 640, 3), 114, dtype=np.float32)
    padded[:small.shape[0], :small.shape[1]] = small
    for x, y, bw, bh, score, cls in model.infer(padded):
        if int(cls) == 2:  # COCO car, score >= 0.60 set in the detector
            yield (float(x / (ratio*w)), float((x+bw) / (ratio*w)),
                   float((y+bh) / (ratio*h)), float(y / (ratio*h)), float(score))

def in_path(box):
    left, right, bottom, _, _ = box
    return left <= 0.5 <= right and 0.70 <= bottom < 0.95

def decide(cars):
    blocked = any(in_path(box) for box in cars)
    return 0.6 if blocked else 0.0

def analyze(model, rgb):
    cars = list(detect_cars(model, rgb))
    return cars, decide(cars)

def diagnostic(bgr, cars, brake):
    # Visualize the same decision boundary as in_path, with normalized image coordinates.
    im = cv2.resize(bgr, (1280, 720))
    h,w = im.shape[:2]
    for left,right,bottom,top,conf in cars:
        box=(left,right,bottom,top,conf)
        if bottom >= .95 or bottom < .70 or right-left < .08:
            continue
        color = (47, 125, 255) if in_path(box) else (196, 234, 105)
        x1,y1=max(0,round(left*w)),max(0,round(top*h))
        x2,y2=min(w-1,round(right*w)),min(h-1,round(bottom*h))
        cv2.rectangle(im,(x1,y1),(x2,y2),color,4,cv2.LINE_AA)
        label=f'car {conf:.2f}'
        cv2.rectangle(im,(x1,y1-38),(x1+152,y1),color,-1)
        cv2.putText(im,label,(x1+9,y1-10),cv2.FONT_HERSHEY_SIMPLEX,.85,(33,30,15),2,cv2.LINE_AA)
    x=w//2
    cv2.line(im,(x,int(h*.70)),(x,int(h*.95)),(55,225,255),6,cv2.LINE_AA)
    for y in (int(h*.70),int(h*.95)):
        cv2.line(im,(x-13,y),(x+13,y),(55,225,255),5,cv2.LINE_AA)
    return im

def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--input',type=Path,default=HERE/'input.mp4')
    ap.add_argument('--out',type=Path,default=HERE/'output')
    ap.add_argument('--video',action='store_true',help='Save the diagnostic video with OpenCV.')
    args=ap.parse_args()
    cv2.setNumThreads(4)
    model=YoloX(str(HERE/'yolox.onnx'),confThreshold=0.60)
    cap=cv2.VideoCapture(str(args.input))
    if not cap.isOpened(): raise RuntimeError('Cannot open input video')
    fps=cap.get(cv2.CAP_PROP_FPS)
    args.out.mkdir(parents=True,exist_ok=True)
    writer=None
    if args.video:
        writer=cv2.VideoWriter(str(args.out/'analysis.mp4'),cv2.VideoWriter_fourcc(*'mp4v'),fps,(1280,720))
        if not writer.isOpened(): raise RuntimeError('Cannot open video writer')
    hits=[]
    n=0
    try:
        with (args.out/'decisions.csv').open('w',encoding='utf-8',newline='') as stream:
            log=csv.writer(stream)
            log.writerow(['video_index','video_time_s','car_count','brake_request','left','right','bottom','confidence'])
            while True:
                ok,bgr=cap.read()
                if not ok: break
                rgb=cv2.cvtColor(bgr,cv2.COLOR_BGR2RGB)
                cars,brake=analyze(model,rgb)
                if brake: hits.append(n)
                # Log the decision candidate if present, otherwise the highest-scoring car.
                chosen=max(cars,key=lambda b:(in_path(b),b[-1]),default=None)
                coords=['']*4 if chosen is None else [round(chosen[j],5) for j in (0,1,2,4)]
                log.writerow([n,round(n/fps,4),len(cars),brake,*coords])
                if writer or n in (48,78,102):
                    view=diagnostic(bgr,cars,brake)
                    if n in (48,78,102):
                        cv2.imwrite(str(args.out/f'frame-{n}.jpg'),view,[cv2.IMWRITE_JPEG_QUALITY,95])
                    if writer: writer.write(view)
                n+=1
    finally:
        cap.release()
        if writer: writer.release()
    if not n: raise ValueError('Video contains no readable frames')
    print('Frames:',n, 'FPS:',fps, 'Brake requests:',len(hits), 'Frame indices:',hits)

if __name__=='__main__': main()
