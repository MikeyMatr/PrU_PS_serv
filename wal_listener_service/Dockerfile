FROM python:3.11-slim-buster

WORKDIR /app

COPY wal_listener_service/requirements.txt .

RUN apt-get update && apt-get install -y \
    libpq-dev \
    gcc \
    --no-install-recommends && \
    rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir -r requirements.txt

COPY wal_listener_service/wal_to_kafka.py .

ENV PYTHONUNBUFFERED 1

CMD ["python", "wal_to_kafka.py"]