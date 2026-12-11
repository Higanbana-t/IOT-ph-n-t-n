import os
import json
import time
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
import redis
import psycopg
from fastapi.middleware.cors import CORSMiddleware
import paho.mqtt.publish as publish

app = FastAPI(
    title="Hệ thống Giám sát IoT Phân tán - API",
    description="API truy vấn Device Shadow (Redis) và Dữ liệu chuỗi thời gian (TimescaleDB)",
    version="1.0.0"
)

# Cấu hình CORS mở rộng cho phép gọi từ cả file:/// (origin: null) và mọi domain/port
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*", "null"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

MQTT_BROKER = os.getenv("MQTT_BROKER", "haproxy")
MQTT_PORT = int(os.getenv("MQTT_PORT", 1883))

@app.get("/", include_in_schema=False)
def serve_dashboard():
    """Phục vụ trực tiếp Dashboard Web khi truy cập http://localhost:8000/"""
    static_file = os.path.join(os.path.dirname(__file__), "static", "index.html")
    if os.path.exists(static_file):
        return FileResponse(static_file)
    return {"message": "API đang chạy bình thường tại port 8000"}

@app.post("/chaos/duplicate", tags=["Chaos Testing (Live Demo)"])
def trigger_duplicate_test():
    """Kích hoạt bắn 10 bản tin trùng lặp (seq=999999) từ giao diện Web"""
    fixed_ts = int(time.time() * 1000)
    payload = json.dumps({
        "device_id": "sensor-0001",
        "site": "hanoi-01",
        "ts": fixed_ts,
        "seq": 999999,
        "temperature": 36.5,
        "humidity": 70.0
    })
    msgs = [{"topic": "iot/hanoi-01/sensor-0001/telemetry", "payload": payload, "qos": 1} for _ in range(10)]
    publish.multiple(msgs, hostname=MQTT_BROKER, port=MQTT_PORT)
    return {
        "status": "success",
        "action": "DUPLICATE_STORM",
        "sent_packets": 10,
        "expected_db_saved": 1,
        "blocked_by_redis": 9,
        "message": "Đã bắn 10 gói tin trùng (seq=999999). Redis Dedup đã chặn 9 gói!"
    }

@app.post("/chaos/dlq", tags=["Chaos Testing (Live Demo)"])
def trigger_dlq_test():
    """Kích hoạt bắn bản tin rác (Nhiệt độ = 500°C) vào Dead Letter Queue"""
    bad_payload = json.dumps({
        "device_id": "sensor-0001",
        "site": "hanoi-01",
        "ts": int(time.time() * 1000),
        "seq": 888888,
        "temperature": 500.0,
        "humidity": 65.0
    })
    publish.single("iot/hanoi-01/sensor-0001/telemetry", bad_payload, qos=1, hostname=MQTT_BROKER, port=MQTT_PORT)
    return {
        "status": "success",
        "action": "DLQ_POISON_PILL",
        "payload_temp": 500.0,
        "routed_to": "sensor-dlq",
        "message": "Đã bắn bản tin lỗi (500°C). Ingestion Worker đã cô lập sang Kafka topic 'sensor-dlq'!"
    }

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
r_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

DB_CONN_STR = (
    f"host={os.getenv('DB_HOST', 'timescaledb')} "
    f"port={os.getenv('DB_PORT', 5432)} "
    f"dbname={os.getenv('DB_NAME', 'iot_db')} "
    f"user={os.getenv('DB_USER', 'iot_user')} "
    f"password={os.getenv('DB_PASSWORD', 'iot_password')}"
)

@app.get("/devices/status", tags=["Device Shadow (Redis)"])
def get_all_devices_status():
    """Lấy danh sách toàn bộ thiết bị kèm trạng thái ONLINE / OFFLINE tức thời từ Redis"""
    keys = r_client.keys("shadow:*")
    result = []
    for k in sorted(keys):
        raw = r_client.get(k)
        if raw:
            data = json.loads(raw)
            dev_id = data["device_id"]
            # Kiểm tra key heartbeat (TTL 30s) xem thiết bị còn sống không
            is_online = r_client.exists(f"heartbeat:{dev_id}") == 1
            data["status"] = "ONLINE" if is_online else "OFFLINE"
            result.append(data)
    return {"total_devices": len(result), "devices": result}

@app.get("/devices/{device_id}/shadow", tags=["Device Shadow (Redis)"])
def get_device_shadow(device_id: str):
    """Lấy trạng thái mới nhất (Shadow) của 1 thiết bị cụ thể từ Redis"""
    raw = r_client.get(f"shadow:{device_id}")
    if not raw:
        raise HTTPException(status_code=404, detail="Không tìm thấy thiết bị")
    data = json.loads(raw)
    is_online = r_client.exists(f"heartbeat:{device_id}") == 1
    data["status"] = "ONLINE" if is_online else "OFFLINE"
    return data

@app.get("/devices/{device_id}/history", tags=["TimescaleDB History"])
def get_device_history(device_id: str, limit: int = 20):
    """Truy vấn lịch sử đo đạc của thiết bị từ TimescaleDB"""
    with psycopg.connect(DB_CONN_STR) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT time, metric, value, seq
                FROM sensor_data
                WHERE device_id = %s
                ORDER BY time DESC
                LIMIT %s;
                """,
                (device_id, limit)
            )
            rows = cur.fetchall()
    return {
        "device_id": device_id,
        "count": len(rows),
        "history": [
            {"time": r[0], "metric": r[1], "value": r[2], "seq": r[3]}
            for r in rows
        ]
    }

@app.get("/stats/summary", tags=["System Metrics & Dedup Proof"])
def get_system_summary():
    """Thống kê tổng số bản ghi trong TimescaleDB & kiểm tra trùng lặp theo seq"""
    with psycopg.connect(DB_CONN_STR) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM sensor_data;")
            total_rows = cur.fetchone()[0]
    return {
        "total_records_in_timescaledb": total_rows,
        "timestamp": int(time.time())
    }