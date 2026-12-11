import os
import json
import paho.mqtt.client as mqtt
from confluent_kafka import Producer

MQTT_BROKER = os.getenv("MQTT_BROKER", "haproxy")
MQTT_PORT = int(os.getenv("MQTT_PORT", 1883))
MQTT_TOPIC = "$share/ingest/iot/+/+/telemetry"

KAFKA_BROKERS = os.getenv("KAFKA_BROKERS", "kafka:9092")
TOPIC_RAW = "sensor-raw"
TOPIC_DLQ = "sensor-dlq"

# Cấu hình Kafka Producer Idempotent & acks=all để không mất và không trùng tin
producer_conf = {
    "bootstrap.servers": KAFKA_BROKERS,
    "enable.idempotence": True,
    "acks": "all",
    "retries": 5,
    "linger.ms": 5
}
producer = Producer(producer_conf)
print(f"[Ingestion Worker] Đã khởi tạo Kafka Producer tới {KAFKA_BROKERS}")

def delivery_report(err, msg):
    if err is not None:
        print(f"[Worker] Lỗi ghi Kafka: {err}")

def validate_payload(data):
    required = ("device_id", "ts", "seq", "temperature", "humidity")
    if not all(k in data for k in required):
        return False, "Thiếu trường bắt buộc"
    if not (-50.0 <= float(data["temperature"]) <= 100.0):
        return False, "Nhiệt độ ngoài ngưỡng hợp lý"
    if not (0.0 <= float(data["humidity"]) <= 100.0):
        return False, "Độ ẩm ngoài ngưỡng hợp lý"
    return True, "OK"

def on_connect(client, userdata, flags, reason_code, properties):
    print(f"[Ingestion Worker] Đã kết nối EMQX qua HAProxy. Lắng nghe: {MQTT_TOPIC}")
    client.subscribe(MQTT_TOPIC, qos=1)

def on_message(client, userdata, msg):
    raw_bytes = msg.payload
    try:
        payload = json.loads(raw_bytes.decode("utf-8"))
        is_valid, reason = validate_payload(payload)

        if is_valid:
            device_id = str(payload["device_id"])
            # Ghi vào sensor-raw với key=device_id để giữ đúng thứ tự theo từng thiết bị
            producer.produce(
                TOPIC_RAW,
                key=device_id.encode("utf-8"),
                value=raw_bytes,
                callback=delivery_report
            )
            print(f"[Worker -> Kafka] Đã đẩy thiết bị {device_id} | seq={payload['seq']}")
        else:
            # Bản tin lỗi đẩy sang Dead Letter Queue (sensor-dlq)
            dlq_msg = json.dumps({"reason": reason, "raw": payload}).encode("utf-8")
            producer.produce(TOPIC_DLQ, value=dlq_msg)
            print(f"[Worker -> DLQ] Bản tin không hợp lệ ({reason})")

        producer.poll(0)

    except Exception as e:
        producer.produce(TOPIC_DLQ, value=raw_bytes)
        print(f"[Worker] Lỗi parse JSON, đã chuyển sang DLQ: {e}")

if __name__ == "__main__":
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(MQTT_BROKER, MQTT_PORT, 60)
    try:
        client.loop_forever()
    finally:
        producer.flush()