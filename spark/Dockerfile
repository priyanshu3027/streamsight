FROM apache/spark:4.1.4-python3

ARG KAFKA_CONNECTOR=org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4

USER root

# Resolve the Kafka connector once at build time and put it on Spark's
# classpath, so the job starts without downloading anything.
RUN echo "" > /tmp/noop.py \
    && /opt/spark/bin/spark-submit --master "local[1]" \
        --conf spark.jars.ivy=/tmp/ivy \
        --packages "${KAFKA_CONNECTOR}" /tmp/noop.py \
    && cp /tmp/ivy/jars/*spark-sql-kafka-0-10* \
          /tmp/ivy/jars/*spark-token-provider-kafka-0-10* \
          /tmp/ivy/jars/*kafka-clients* \
          /tmp/ivy/jars/*commons-pool2* /opt/spark/jars/ \
    && rm -rf /tmp/ivy /tmp/noop.py

COPY requirements.txt /tmp/requirements.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements.txt

# Make PySpark importable by plain python3 as well, so the tests run in this image.
RUN ln -s /opt/spark/python/lib/py4j-*-src.zip /opt/spark/python/lib/py4j-src.zip

ENV PYTHONPATH=/opt/streamsight/app:/opt/spark/python:/opt/spark/python/lib/py4j-src.zip \
    PYTHONUNBUFFERED=1 \
    TZ=UTC

COPY streamsight /opt/streamsight/app/streamsight
COPY tests /opt/streamsight/app/tests

RUN mkdir -p /opt/streamsight/checkpoints && chown -R spark:spark /opt/streamsight

USER spark
WORKDIR /opt/streamsight/app

CMD ["/opt/spark/bin/spark-submit", "--master", "local[2]", "--driver-memory", "1g", "streamsight/job.py"]
