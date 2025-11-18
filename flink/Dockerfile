FROM flink:1.18.1-scala_2.12-java11

USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
    python3 python3-pip curl ca-certificates && \
    rm -rf /var/lib/apt/lists/*

# Enable PyFlink on JM/TM by adding flink-python jar to lib (ignore if already present)
RUN bash -lc 'ls /opt/flink/opt/flink-python-*.jar >/dev/null 2>&1 && cp /opt/flink/opt/flink-python-*.jar /opt/flink/lib/ || true'

# Extract PyFlink sources so the runtime can find real 'bin' scripts
RUN python3 - <<'PY'
import os, zipfile
z = '/opt/flink/opt/python/pyflink.zip'
out = '/opt/flink/opt/python'
if os.path.exists(z):
    with zipfile.ZipFile(z) as zf:
        zf.extractall(out)
PY

# Ensure UDF runner scripts are executable by the Flink user
RUN bash -lc 'if [ -d /opt/flink/opt/python/pyflink/bin ]; then chmod -R a+rx /opt/flink/opt/python/pyflink/bin; fi'

# Install required Python libs only (PyFlink provided by Flink distribution)
# Note: Do NOT install 'apache-flink' here to avoid building 'pemja' which
# requires JDK headers and is unnecessary in the official Flink image.
RUN python3 -m pip install --no-cache-dir --upgrade pip setuptools wheel && \
    python3 -m pip install --no-cache-dir \
      cassandra-driver==3.28.0 \
      protobuf==3.20.* \
      cloudpickle==2.2.1 \
      grpcio \
      apache-beam==2.48.0


RUN python3 -m pip install --no-cache-dir \
      avro-python3
# Add Kafka SQL connector compatible with Flink 1.18
RUN curl -fsSL -o /opt/flink/lib/flink-sql-connector-kafka-3.1.0-1.18.jar \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.1.0-1.18/flink-sql-connector-kafka-3.1.0-1.18.jar

# Enable JSON format by downloading the matching jar
RUN curl -fsSL -o /opt/flink/lib/flink-json-1.18.1.jar \
    https://repo1.maven.org/maven2/org/apache/flink/flink-json/1.18.1/flink-json-1.18.1.jar

WORKDIR /opt/app
ENV PYTHONUNBUFFERED=1
# Ensure Python can import PyFlink bundled in the Flink image
# Include the directory and the zip archives explicitly so zipimport can find them
ENV PYTHONPATH=/opt/flink/opt/python:/opt/flink/opt/python/pyflink.zip:/opt/flink/opt/python/py4j-0.10.9.7-src.zip

# Default entrypoint in base image; we pass commands like 'jobmanager'/'taskmanager'
