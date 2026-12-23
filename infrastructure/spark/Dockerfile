# Spark 4.1.4 with Python. 4.1 is the newest Spark that Iceberg (needed in step 3d) supports.
FROM apache/spark:4.1.4-python3

USER root
COPY conf/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
RUN mkdir -p /opt/spark/ivy && chown -R spark /opt/spark/ivy
USER spark

# Download the Kafka connector and everything it needs now, while building the image.
# The container then starts without the internet and always uses exactly these versions.
RUN echo "from pyspark.sql import SparkSession; SparkSession.builder.getOrCreate().stop()" > /tmp/warm.py \
 && /opt/spark/bin/spark-submit /tmp/warm.py \
 && rm /tmp/warm.py
