FROM python:3.10-slim

LABEL maintainer="nutrition-team"
LABEL version="1.0.0"
LABEL description="Data Generator for Nutrition Streaming Platform"

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
    KAFKA_TOPIC=ngs-raw-reads \
    PRODUCER_RATE=10 \
    PRODUCER_DURATION=0

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY nutrition_producer.py .
COPY check_kafka.py .

RUN useradd -m -u 1000 producer && \
    chown -R producer:producer /app

USER producer

HEALTHCHECK --interval=30s --timeout=5s --retries=3 \
    CMD python check_kafka.py || exit 1

ENTRYPOINT ["python", "nutrition_producer.py"]
CMD ["--rate", "10", "--duration", "0"]