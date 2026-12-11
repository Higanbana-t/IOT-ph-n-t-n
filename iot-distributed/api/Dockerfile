FROM python:3.12-slim
WORKDIR /app

# 1. Lấy trực tiếp psycopg và redis từ image của writer (Đã build sẵn trong máy)
COPY --from=iot-distributed-writer:latest /usr/local/lib/python3.12/site-packages /usr/local/lib/python3.12/site-packages

# 2. Tải thêm fastapi, uvicorn và paho-mqtt
RUN pip install --no-cache-dir --default-timeout=1000 fastapi==0.115.0 uvicorn==0.30.6 paho-mqtt==2.1.0

COPY . .
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]