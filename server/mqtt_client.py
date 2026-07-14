import os
import time
import json
import ssl
import tempfile
import django
import paho.mqtt.client as mqtt

# 1. Khởi tạo môi trường Django
os.environ.setdefault('DJANGO_SETTINGS_MODULE', 'server.settings') 
django.setup()

from dashboard.models import SensorData, DeviceStatus

# 2. Cấu hình thông số AWS IoT Core
AWS_ENDPOINT = "azi4l8ersx95s-ats.iot.ap-southeast-2.amazonaws.com"
PORT = 8883
CLIENT_ID = "Django_Server_Client"

TOPIC_SENSOR_SUB = "gateway/sensor/data"
TOPIC_STATUS_SUB = "gateway/status/#"
TOPIC_CONTROL_PUB = "gateway/control/device"

# ========================================================
# 3. NHÚNG CHỨNG CHỈ TRỰC TIẾP DẠNG CHUỖI
# ========================================================

AWS_CERT_CA = """-----BEGIN CERTIFICATE-----
MIIDQTCCAimgAwIBAgITBmyfz5m/jAo54vB4ikPmljZbyjANBgkqhkiG9w0BAQsF
ADA5MQswCQYDVQQGEwJVUzEPMA0GA1UEChMGQW1hem9uMRkwFwYDVQQDExBBbWF6
b24gUm9vdCBDQSAxMB4XDTE1MDUyNjAwMDAwMFoXDTM4MDExNzAwMDAwMFowOTEL
MAkGA1UEBhMCVVMxDzANBgNVBAoTBkFtYXpvbjEZMBcGA1UEAxMQQW1hem9uIFJv
b3QgQ0EgMTCCASIwDQYJKoZIhvcNAQEBBQADggEPADCCAQoCggEBALJ4gHHKeNXj
ca9HgFB0fW7Y14h29Jlo91ghYPl0hAEvrAIthtOgQ3pOsqTQNroBvo3bSMgHFzZM
9O6II8c+6zf1tRn4SWiw3te5djgdYZ6k/oI2peVKVuRF4fn9tBb6dNqcmzU5L/qw
IFAGbHrQgLKm+a/sRxmPUDgH3KKHOVj4utWp+UhnMJbulHheb4mjUcAwhmahRWa6
VOujw5H5SNz/0egwLX0tdHA114gk957EWW67c4cX8jJGKLhD+rcdqsq08p8kDi1L
93FcXmn/6pUCyziKrlA4b9v7LWIbxcceVOF34GfID5yHI9Y/QCB/IIDEgEw+OyQm
jgSubJrIqg0CAwEAAaNCMEAwDwYDVR0TAQH/BAUwAwEB/zAOBgNVHQ8BAf8EBAMC
AYYwHQYDVR0OBBYEFIQYzIU07LwMlJQuCFmcx7IQTgoIMA0GCSqGSIb3DQEBCwUA
A4IBAQCY8jdaQZChGsV2USggNiMOruYou6r4lK5IpDB/G/wkjUu0yKGX9rbxenDI
U5PMCCjjmCXPI6T53iHTfIUJrU6adTrCC2qJsZjl3bepXFlSlzwPZPIlz3/N6qoM
P0CZFlrIlElOOnt+IgEEFCSRsQikGQIG4J7FqjWAC1R90R03Zt+l7zX9c6p0GjPG
yD6L6k5D3aPndJOTLzO7tB9lq9xY2cWJ7H0oG7Kk1B72b7V723oF9Fm7yJbJ9aU6
w+y1G8/uQnO7i1q44r+4zFvL9+E11rNvwBw9z1bQG/2R0U/a1OAKiI/F0iB1b/4B
rA97A8R/93jUj48+o/6+O/2oWc04
-----END CERTIFICATE-----"""

AWS_CERT_CRT = """-----BEGIN CERTIFICATE-----
MIIDWTCCAkGgAwIBAgIUSw///ohm2Lkgs5qxv404HP9zwCIwDQYJKoZIhvcNAQEL
BQAwTTFLMEkGA1UECwxCQW1hem9uIFdlYiBTZXJ2aWNlcyBPPUFtYXpvbi5jb20g
SW5jLiBMPVNlYXR0bGUgU1Q9V2FzaGluZ3RvbiBDPVVTMB4XDTI2MDcwODE2MTQy
NVoXDTQ5MTIzMTIzNTk1OVowHjEcMBoGA1UEAwwTQVdTIElvVCBDZXJ0aWZpY2F0
ZTCCASIwDQYJKoZIhvcNAQEBBQADggEPADCCAQoCggEBAMoa2sZInvTBdYnNb9wq
CTvvrI8qKznKk1BU7/0YoldzlkJCetwgr1ApjBdPdfiUe3XigInqELl+L9NLgGGm
wRxILTVMEXmBzidKztgm+c/6Ip3qnAp5sXWc0+AZX7KR2fv0ZnAGuEfB8kj/tfQS
5DfYff11oxJfisMGlZrStH5cLiKtagSVVrVE6tupH52+3gt4AkJgBu2taxY6YGo/
1MF5l8ZHlq67+xWQmHdVQmq1PqL02vCwq0XwONEkL2Z2hs5Er92iw3Kp+r6OOoRz
iE/+CVfRUVoFIPRMCmw3lrImsaDLK1gLeA7H8fFnJnioBvwgpNNWfVOKLsA7+O1J
sAcCAwEAAaNgMF4wHwYDVR0jBBgwFoAUQWhtHAPE5ENouipeRm+M5lPdr7UwHQYD
VR0OBBYEFOc9fbcjvwl2Gm3HIng8GizAtpnwMAwGA1UdEwEB/wQCMAAwDgYDVR0P
AQH/BAQDAgeAMA0GCSqGSIb3DQEBCwUAA4IBAQBhP6ulxen+S4u1MOPTxw16WT78
2+Uh5ssemB2MW5Kns+XYM94fricyyTJKYV7GexZ7VdV/TAJUpz8TGXfmQdCdQb6j
oyun0RS+zu6KwC8txnoFJk6Pvz5Gaxk4nE4DfiYNyMy2t2LSN9/VsK2pImpX6kic
wXbltbAr5WOTbnQWEp6kBcVei1kNblmuJDQAQITf6e6A0hAz2zx9ET1W1/cknazm
DEcv27CHfxObyqqpE5ok+PQ9bc/36kAnq8NeqqOUIhscKpGfIAoPgzzdE/qiokBc
YIP+Izz58fKXbZMttGPrqfHC9PfI1XRCvA02VtIpZKc5a6kTzVOtFe6AsvgQ
-----END CERTIFICATE-----"""

AWS_CERT_PRIVATE = """-----BEGIN RSA PRIVATE KEY-----
MIIEowIBAAKCAQEAyhraxkie9MF1ic1v3CoJO++sjyorOcqTUFTv/RiiV3OWQkJ6
3CCvUCmMF091+JR7deKAieoQuX4v00uAYabBHEgtNUwReYHOJ0rO2Cb5z/oineqc
CnmxdZzT4BlfspHZ+/RmcAa4R8HySP+19BLkN9h9/XWjEl+KwwaVmtK0flwuIq1q
BJVWtUTq26kfnb7eC3gCQmAG7a1rFjpgaj/UwXmXxkeWrrv7FZCYd1VCarU+ovTa
8LCrRfA40SQvZnaGzkSv3aLDcqn6vo46hHOIT/4JV9FRWgUg9EwKbDeWsiaxoMsr
WAt4Dsfx8WcmeKgG/CCk01Z9U4ouwDv47UmwBwIDAQABAoIBAHSXH2RJ2qFZxWO0
xvYcre0Mq+B/NCaHrYonJbc9cdG/VYxt65B3rosxHKcJ6QV5KuvrublV9UX8/LwJ
D0vGNhsJrELV2jLdZj8WkdLyUSTgqP2urUwBvhUaXsQl/yX1q+oEqN+xkLectBfW
pHHkQBHTa4M/TM65nUQ61S1WpldJ8BIZG40ofOT9ZImf+d7IyMuh5eVGqwGoxxDQ
MQzr7V+SzVlxDaAXCycXRv9G2OpnjPerHWR4WDy1AvGD0yEUfmVxCJDKgLzGwNN8
r+0Q6WCoPi7LBZijDwmM+LG144PwDZY1tdAGQHuRep0sBTdpZgOGx83kfeyA+VUz
4a3u2EkCgYEA/uqDqcDRei/GbyYTTh8Qe8cMJ2LLuPIZLdj4C49hYjGOs4MAlVJ9
c/8Ot7eycjTniAEYed8Ya310XNXi4eEacleJyGmb66MPVLawZpQXu2f/Tt2Pn6Yr
qRcL6aR43ep86kyyTrNcKCjaPELiDHZoir1sFlUNniYsYGQkMWzZZD0CgYEAyvba
dJug2pFvxAodI1jdvqT1+k+efJSD/Xh4x6WbSBpoi8LZ97sM7vwcM1On/Diy0MgC
aavHCJjk18XhCCZ6GbEN+TqZdPnk1j2C8siV4YxBETk85AWZ1ZngbbXbtTnpDWAI
ZOOaSLOZJjjTKGGVMVXWVEv47o4Bk4Q7NsZOtZMCgYBrg4ueeBWhvC6sSFnSFCYG
npAQuImF6o4WGTGc5o9DM/Wk3rbLQ+xnlQanE9IuewPAB/5DwIVzKImAcjFr5V4b
JbKWFXzOqIpZx2elDAbqYtV6dNYTlqlJes/qbhUQO8sNouV9bgaLZZeN3QOsD/DN
u1CwJpVEw4Lp8LKXKfqSXQKBgE4pHhuFyz4gf+AI3Qu9rzc5o5hPjQMA1ouIF0sb
FV+A+/3GfdYO7H4kDGAfuTNCSmpoe7Vh93XyGz6U74IJ/z9hlbYCwRHxIhT2/zSr
1jxTnMMbPb26AnHlni3huMhjksIZ12Gy3LleoH29qGOGoMOtAKrZzvVfLnA2ne8M
E0eNAoGBAOOqDn+WimDw2yvgEvkd/7YwQsQCeuJemTSdpNMRD9d7z+RAG9bnDhk0
dqH8lQ6vAMFcUBVvsOP7qd16woozefWIP1QWGYVANp6hzNaG9+RWncZk+nJ8UXZf
FURyReQftLapDjLhI39n2fw/RKwPbneU63Ryza/RuDLfVH/v97fd
-----END RSA PRIVATE KEY-----"""

# Hàm hỗ trợ tạo file tạm thời từ chuỗi
def create_temp_cert_file(cert_string):
    fd, path = tempfile.mkstemp(suffix=".pem", text=True)
    with os.fdopen(fd, 'w') as f:
        f.write(cert_string.strip())
    return path

# ========================================================

# 4. Các hàm Callback xử lý sự kiện MQTT
def on_connect(client, userdata, flags, rc):
    if rc == 0:
        print("[MQTT] Kết nối thành công tới AWS IoT Core!")
        client.subscribe(TOPIC_SENSOR_SUB, qos=1)
        client.subscribe(TOPIC_STATUS_SUB, qos=1)
        print(f"[MQTT] Đã subscribe: {TOPIC_SENSOR_SUB} & {TOPIC_STATUS_SUB}")
    else:
        print(f"[MQTT] Kết nối thất bại. Mã lỗi (rc): {rc}")

def on_disconnect(client, userdata, rc):
    print("[MQTT] Đã ngắt kết nối. Đang thử kết nối lại...")
    while True:
        try:
            client.reconnect()
            break
        except Exception as e:
            print(f"[MQTT] Lỗi kết nối lại: {e}. Thử lại sau 5 giây...")
            time.sleep(5)

def on_message(client, userdata, msg):
    try:
        topic = msg.topic
        payload = msg.payload.decode('utf-8')
        data = json.loads(payload)

        # Xử lý dữ liệu cảm biến
        if topic == TOPIC_SENSOR_SUB:
            # Lấy bản ghi gần nhất trong Database
            latest_record = SensorData.objects.order_by('-timestamp').first()
            
            # Lấy giá trị từ MQTT (nếu không có sẽ trả về None)
            temp_val = data.get("temperature")
            hum_val = data.get("humidity")
            
            # Nếu tin nhắn CHỈ có Nhiệt độ, mượn lại Độ ẩm cũ
            if temp_val is not None and hum_val is None:
                hum_val = latest_record.humidity if latest_record else 0.0
                
            # Nếu tin nhắn CHỈ có Độ ẩm, mượn lại Nhiệt độ cũ
            elif hum_val is not None and temp_val is None:
                temp_val = latest_record.temperature if latest_record else 0.0
                
            # Lưu vào Database với đầy đủ cả 2 thông số
            SensorData.objects.create(
                temperature=temp_val or 0.0,
                humidity=hum_val or 0.0
            )
            print(f"[DB] Đã lưu đầy đủ: Nhiệt độ {temp_val}°C - Độ ẩm {hum_val}%")

        # Xử lý dữ liệu trạng thái thiết bị
# Xử lý dữ liệu trạng thái thiết bị
        elif topic.startswith("gateway/status"):
            # Lấy key đầu tiên trong JSON làm tên thiết bị (ví dụ: "relay_2")
            # và giá trị của nó làm status (ví dụ: 0)
            try:
                # data.keys() sẽ trả về danh sách các key, ta lấy cái đầu tiên
                device_name = list(data.keys())[0]
                status_val = data[device_name]
                
                # Chuyển đổi trạng thái sang dạng số 0/1
                if isinstance(status_val, str):
                    status_val = 1 if status_val.upper() in ["ON", "1", "TRUE"] else 0
                else:
                    status_val = int(status_val)
                
                # Cập nhật DB
                DeviceStatus.objects.update_or_create(
                    device_name=device_name,
                    defaults={'status': status_val}
                )
                print(f"[DB] Đã cập nhật: {device_name} -> {'ON' if status_val == 1 else 'OFF'}")
            
            except Exception as e:
                print(f"[ERROR] Cấu trúc JSON không hợp lệ: {e}")

    except json.JSONDecodeError:
        print("[MQTT] Lỗi định dạng JSON.")
    except Exception as e:
        print(f"[MQTT] Lỗi xử lý message: {e}")

# 5. Thiết lập và chạy Client
def run_mqtt_client():
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION1, CLIENT_ID)
    

    print("[SYSTEM] Đang nạp chứng chỉ vào bộ nhớ tạm...")
    ca_path = create_temp_cert_file(AWS_CERT_CA)
    cert_path = create_temp_cert_file(AWS_CERT_CRT)
    key_path = create_temp_cert_file(AWS_CERT_PRIVATE)

    try:
        client.tls_set(
            ca_certs=ca_path,
            certfile=cert_path,
            keyfile=key_path,
            tls_version=ssl.PROTOCOL_TLSv1_2
        )
    except Exception as e:
        print(f"[LỖI] Cấu hình bảo mật thất bại: {e}")
        return

    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message

    print("[MQTT] Đang khởi tạo kết nối AWS...")
    client.connect(AWS_ENDPOINT, PORT, keepalive=60)
    
    # Xóa file tạm ngay sau khi TLS context đã đọc xong (để dọn dẹp)
    try:
        os.remove(ca_path)
        os.remove(cert_path)
        os.remove(key_path)
        print("[SYSTEM] Đã dọn dẹp file chứng chỉ tạm.")
    except Exception as e:
        pass

    client.loop_forever()

if __name__ == '__main__':
    run_mqtt_client()