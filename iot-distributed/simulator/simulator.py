import sys
import time
import json
import random
import paho.mqtt.client as mqtt

BROKER = "localhost"
PORT = 1883
NUM_DEVICES = 10
SITE = "hanoi-01"

client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"iot-sim-{random.randint(1000,9999)}")
client.connect(BROKER, PORT, 60)
client.loop_start()

def run_duplicate_test():
    """Bắn cố tình 1 gói tin (seq=999999) lặp lại 10 lần để chứng minh Redis Dedup chặn đứng"""
    fixed_ts = int(time.time() * 1000)
    payload = {
        "device_id": "sensor-0001",
        "site": SITE,
        "ts": fixed_ts,
        "seq": 999999,
        "temperature": 36.5,
        "humidity": 70.0
    }
    topic = f"iot/{SITE}/sensor-0001/telemetry"
    print(f"[TEST TRÙNG LẶP] Đang bắn 10 bản tin Y HỆT NHAU (seq=999999, ts={fixed_ts})...")
    for i in range(1, 11):
        client.publish(topic, json.dumps(payload), qos=1)
        print(f"  -> Lần bắn thứ {i}/10")
        time.sleep(0.1)
    print("[HOÀN TẤT] Hãy kiểm tra log của writer: 1 bản được lưu, 9 bản bị Redis chặn!")

def run_dlq_test():
    """Bắn bản tin sai quy chuẩn (nhiệt độ 500 độ C) để chứng minh Worker đẩy sang sensor-dlq"""
    bad_payload = {
        "device_id": "sensor-0001",
        "site": SITE,
        "ts": int(time.time() * 1000),
        "seq": 888888,
        "temperature": 500.0,  # Vượt ngưỡng hợp lý (-50 đến 100)
        "humidity": 65.0
    }
    topic = f"iot/{SITE}/sensor-0001/telemetry"
    print("[TEST DLQ] Đang bắn bản tin lỗi (Nhiệt độ = 500°C)...")
    client.publish(topic, json.dumps(bad_payload), qos=1)
    time.sleep(0.5)
    print("[HOÀN TẤT] Hãy kiểm tra log của worker: Bản tin đã bị tống vào nhánh sensor-dlq!")

def run_normal_simulation():
    devices = {
        f"sensor-{i:04d}": {
            "temp": round(random.uniform(25.0, 30.0), 2),
            "hum": round(random.uniform(60.0, 75.0), 2),
            "seq": 0
        }
        for i in range(1, NUM_DEVICES + 1)
    }
    print(f"[Simulator] Đang giả lập {NUM_DEVICES} thiết bị gửi dữ liệu liên tục (Nhấn Ctrl+C để dừng)...")
    try:
        while True:
            for dev_id, state in devices.items():
                state["seq"] += 1
                state["temp"] = round(max(15.0, min(45.0, state["temp"] + random.uniform(-0.3, 0.3))), 2)
                state["hum"] = round(max(30.0, min(95.0, state["hum"] + random.uniform(-0.5, 0.5))), 2)

                payload = {
                    "device_id": dev_id,
                    "site": SITE,
                    "ts": int(time.time() * 1000),
                    "seq": state["seq"],
                    "temperature": state["temp"],
                    "humidity": state["hum"]
                }
                client.publish(f"iot/{SITE}/{dev_id}/telemetry", json.dumps(payload), qos=1)
            print(f"[Simulator] Đã gửi chu kỳ seq={devices['sensor-0001']['seq']} cho {NUM_DEVICES} thiết bị.")
            time.sleep(1)
    except KeyboardInterrupt:
        print("\n[Simulator] Đã dừng.")

if __name__ == "__main__":
    if "--dup" in sys.argv:
        run_duplicate_test()
    elif "--dlq" in sys.argv:
        run_dlq_test()
    else:
        run_normal_simulation()
    client.loop_stop()
    client.disconnect()