import cv2
import threading
import time
from flask import Flask, Response, render_template_string

app = Flask(__name__)

# Biến toàn cục lưu khung hình mới nhất dạng bytes (JPEG)
latest_frame = None
frame_lock = threading.Lock()

# Đổi thành 1, 2... nếu server cắm nhiều camera
CAMERA_INDEX = 2

def capture_frames():
    global latest_frame

    # Dùng CAP_DSHOW nhưng ko ép MJPG và ko ép FPS
    cap = cv2.VideoCapture(CAMERA_INDEX, cv2.CAP_DSHOW)
    cap.set(cv2.CAP_PROP_FRAME_WIDTH, 640)
    cap.set(cv2.CAP_PROP_FRAME_HEIGHT, 480)

    if not cap.isOpened():
        print(f"[LỖI] Không thể mở camera ở index {CAMERA_INDEX}")
        return

    # Đọc bỏ 15 frame đầu để camera tự cân bằng sáng (auto-exposure)
    for _ in range(15):
        cap.read()
        time.sleep(0.05)

    print("[OK] Đã kết nối Logi C270 thành công.")
    while True:
        ret, frame = cap.read()
        if not ret:
            time.sleep(0.2)
            continue

        ret_encode, buffer = cv2.imencode('.jpg', frame, [int(cv2.IMWRITE_JPEG_QUALITY), 80])
        if ret_encode:
            with frame_lock:
                latest_frame = buffer.tobytes()

        time.sleep(0.05)

# Giao diện HTML/CSS/JS
HTML_PAGE = """<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>USB Camera</title>
    <style>
        body {
            margin: 0;
            background: #000;
            color: #fff;
            font-family: sans-serif;
            overflow: hidden;
        }
        main {
            display: grid;
            place-items: center;
            width: 100vw;
            height: 100vh;
        }
        img {
            display: block;
            max-width: 100vw;
            max-height: 100vh;
            object-fit: contain;
        }
        #status {
            position: fixed;
            bottom: 8px;
            left: 12px;
            font-size: 12px;
            background: rgba(0, 0, 0, 0.6);
            padding: 4px 8px;
            border-radius: 4px;
        }
    </style>
</head>
<body>
    <main>
        <img id="camera" alt="USB Camera" src="snapshot.jpg">
    </main>
    <div id="status">waiting for USB Camera...</div>
    <script>
        const img = document.getElementById('camera');
        const status = document.getElementById('status');
        let ok = 0;
        let fail = 0;

        function refresh() {
            img.src = `snapshot.jpg?t=${Date.now()}`;
        }

        img.onload = () => {
            ok += 1;
            status.textContent = `USB Camera online - frames ${ok}`;
        };

        img.onerror = () => {
            fail += 1;
            status.textContent = `waiting for USB Camera - retry ${fail}`;
        };

        refresh();
        setInterval(refresh, 500);
    </script>
</body>
</html>
"""

# Hỗ trợ cả truy cập trực tiếp (/cam3/) lẫn qua Reverse Proxy đã cắt prefix (/)
@app.route('/')
@app.route('/cam3/')
def cam3_page():
    return render_template_string(HTML_PAGE)

@app.route('/snapshot.jpg')
@app.route('/cam3/snapshot.jpg')
def snapshot():
    with frame_lock:
        if latest_frame is None:
            return "Camera offline", 503
        frame_data = latest_frame

    response = Response(frame_data, mimetype='image/jpeg')
    response.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
    return response

if __name__ == '__main__':
    cam_thread = threading.Thread(target=capture_frames, daemon=True)
    cam_thread.start()

    # Lắng nghe trên mọi IP ở cổng 8000
    app.run(host='0.0.0.0', port=8000, threaded=True)