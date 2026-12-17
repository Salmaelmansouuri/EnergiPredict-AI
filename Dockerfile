FROM python:3.11-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl procps && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
ENV PYTHONUNBUFFERED=1 PYTHONPATH=/app SPARK_LOCAL_IP=127.0.0.1 JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
COPY src /app/src
# Download Spark dependencies at build time, rather than during the live demo.
RUN spark-submit --packages io.delta:delta-spark_2.12:3.2.1,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.postgresql:postgresql:42.7.4 /app/src/warmup.py
RUN pip install --no-cache-dir SQLAlchemy==2.0.36 && python -c "import mlflow.store.db.utils"
RUN curl -fL --retry 3 https://repo.maven.apache.org/maven2/io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar -o /usr/local/lib/python3.11/site-packages/pyspark/jars/delta-storage-3.2.1.jar
