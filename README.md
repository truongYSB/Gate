# tải thư viện

<!-- npm install mqtt mcprotocol --> // bỏ vì ở đây không dùng cap mạng
npm install mqtt serialport

# giải thích
Chuỗi lệnh thô (Raw Byte) ép biến M0 bật/tắt theo chuẩn Mitsubishi:
Lệnh ON:  STX + '7' + Địa chỉ M0 đảo byte ('0008') + ETX + Checksum ('02')
Lệnh OFF: STX + '8' + Địa chỉ M0 đảo byte ('0008') + ETX + Checksum ('03')

# Broker URL
## Test local
ws://localhost:9001/mqtt
## Cho Server (Cloud MQTT)
mqtt://broker.emqx.io:1883
## Cho Server (Mosquitto)
ws://localhost:9001
# Phía Unity - LMS
Vào Project Settings -> Player -> Publishing Settings -> Compression Format: Disable. Để LMS hoạt động được.
# Phần camera
Do ban đầu không có kế hoạch thiết kế camera -> làm camera trực tiếp trong server -> đưa tạm vào gitproject để lưu code phần camera.

=> Nên đặt thư mục camera ở ngoài thư mục Gate chứa Gateway (Gate dùng NodeJS, Camera dùng Python)

Trong thư mục Camera chạy lệnh sau để cài thư viện:
## Tạo môi trường ảo:
python -m venv venv
## Kích hoạt môi trường ảo
.\venv\Scripts\Activate.ps1
## Cài đặt thư viện
python -m pip install --upgrade pip
pip install opencv-python flask

