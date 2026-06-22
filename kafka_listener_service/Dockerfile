
FROM python:3.11-slim-buster

WORKDIR /app

COPY kafka_listener_service/requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

COPY kafka_listener_service/kafka_to_telegram.py .

ENV PYTHONUNBUFFERED 1

CMD ["python", "kafka_to_telegram.py"]