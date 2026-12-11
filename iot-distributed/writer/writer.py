import os
import time
import json
from datetime import datetime, timezone
from confluent_kafka import Consumer, KafkaException
import psycopg
import redis

KAFKA_BROKERS = os.getenv("KAFKA_BROKERS", "kafka:9092")
GROUP_ID = os.getenv("KAFKA_GROUP", "iot-db-writer-group")
TOPIC_RAW = "sensor-raw"

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))

DB_CONN_STR = (
    f"host={os.getenv('DB_HOST', 'timescaledb')} "
    f"port={os.getenv('DB_PORT', 5432)} "
    f"dbname={os.getenv('DB_NAME', 'iot_db')} "
    f"user={os.getenv('DB_USER', 'iot_user')} "
    f"password={os.getenv('DB_PASSWORD', 'iot_password')}"
)

BATCH_SIZE = 100          # Gom đủ 100 gói tin hoặc...
FLUSH_INTERVAL = 1.0      # ...sau 1 giây thì ghi xuống DB 1 lần

# Kết nối Redis và TimescaleDB
r_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
db_conn = psycopg.connect(DB_CONN_STR, autocommit=False)

# Cấu hình Kafka Consumer (tắt auto.commit để tự commit sau khi ghi DB thành công)
consumer_conf = {
    "bootstrap.servers": KAFKA_BROKERS,
    "group.id": GROUP_ID,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False
}
consumer = Consumer(consumer_conf)
consumer.subscribe([TOPIC_RAW])

print(f"[DB Writer] Đã kết nối Kafka, Redis, TimescaleDB. Bắt đầu lắng nghe {TOPIC_RAW}...")

def flush_batch(batch_records, shadows):
    if not batch_records:
        return
    try:
        # 1. Batch Insert xuống TimescaleDB (Idempotent với ON CONFLICT DO NOTHING)
        with db_conn.cursor() as cur:
            cur.executemany(
                """
                INSERT INTO sensor_data (time, device_id, site, metric, value, seq)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (device_id, metric, time) DO NOTHING;
                """,
                batch_records
            )
        db_conn.commit()

        # 2. Cập nhật Device Shadow (trạng thái mới nhất) vào Redis bằng Pipeline
        pipe = r_client.pipeline()
        for dev_id, state_json in shadows.items():
            pipe.set(f"shadow:{dev_id}", state_json)
            pipe.set(f"heartbeat:{dev_id}", int(time.time()), ex=30) # Quá 30s không gửi = Offline
        pipe.execute()

        # 3. Commit offset lên Kafka sau khi đã lưu DB an toàn
        consumer.commit(asynchronous=False)
        print(f"[DB Writer] Đã Batch Insert thành công {len(batch_records)} dòng vào TimescaleDB & commit offset.")

    except Exception as e:
        db_conn.rollback()
        print(f"[DB Writer] Lỗi ghi DB, thực hiện rollback (không commit offset để đọc lại): {e}")

if __name__ == "__main__":
    batch_records = []
    shadows = {}
    last_flush = time.time()

    try:
        while True:
            msg = consumer.poll(timeout=0.2)
            if msg is not None:
                if msg.error():
                    print(f"[DB Writer] Kafka error: {msg.error()}")
                else:
                    payload = json.loads(msg.value().decode("utf-8"))
                    device_id = payload["device_id"]
                    seq = payload["seq"]
                    ts_ms = payload["ts"]

                    # Kiểm tra khử trùng lặp (Dedup) trên Redis với TTL 5 phút (300s)
                    dedup_key = f"dedup:{device_id}:{seq}:{ts_ms}"
                    is_new = r_client.set(dedup_key, "1", nx=True, ex=300)

                    if is_new:
                        site = payload.get("site", "hanoi-01")
                        ts = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc)

                        batch_records.append((ts, device_id, site, "temperature", float(payload["temperature"]), seq))
                        batch_records.append((ts, device_id, site, "humidity", float(payload["humidity"]), seq))

                        shadows[device_id] = json.dumps({
                            "device_id": device_id,
                            "site": site,
                            "ts": ts_ms,
                            "seq": seq,
                            "temperature": payload["temperature"],
                            "humidity": payload["humidity"],
                            "last_seen": int(time.time())
                        })
                    else:
                        print(f"[DB Writer] Đã chặn bản tin trùng lặp từ {device_id} (seq={seq})")

            # Kiểm tra điều kiện xả lô (đủ kích thước hoặc hết thời gian chờ)
            if len(batch_records) >= BATCH_SIZE * 2 or (time.time() - last_flush >= FLUSH_INTERVAL and batch_records):
                flush_batch(batch_records, shadows)
                batch_records.clear()
                shadows.clear()
                last_flush = time.time()

    except KeyboardInterrupt:
        print("[DB Writer] Đang dừng...")
    finally:
        flush_batch(batch_records, shadows)
        consumer.close()
        db_conn.close()