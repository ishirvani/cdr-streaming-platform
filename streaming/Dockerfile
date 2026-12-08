FROM eclipse-temurin:17-jdk-jammy

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app \
    HADOOP_USER_NAME=spark

RUN apt-get update && apt-get install -y --no-install-recommends \
    python3 \
    python3-pip \
    && rm -rf /var/lib/apt/lists/* \
    && ln -sf /usr/bin/python3 /usr/bin/python

WORKDIR /app

# Install Python deps first for better layer caching
COPY requirements.txt /app/streaming/requirements.txt
RUN pip3 install --no-cache-dir -r /app/streaming/requirements.txt

# Project package layout: /app/streaming/...
COPY . /app/streaming

# Optional Kafka jars (build with --build-arg INCLUDE_JARS=1 after download)
ARG INCLUDE_JARS=0
RUN if [ "$INCLUDE_JARS" = "1" ]; then \
      python3 /app/streaming/scripts/download_kafka_jars.py || true; \
    fi

WORKDIR /app
CMD ["python3", "-m", "streaming.src.main", "--dataset", "dev"]
