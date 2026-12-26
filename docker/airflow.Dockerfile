FROM apache/airflow:3.3.2-python3.12
USER root
RUN apt-get update && apt-get install -y --no-install-recommends default-jre-headless procps \
 && rm -rf /var/lib/apt/lists/* \
 && mkdir -p /data/lake /opt/jobs-venv && chown -R airflow:0 /data/lake /opt/jobs-venv
USER airflow
# Separate virtualenv so Spark / GX / MLflow never conflict with Airflow's own packages
COPY requirements-jobs.txt /tmp/requirements-jobs.txt
RUN python -m venv /opt/jobs-venv && /opt/jobs-venv/bin/pip install --no-cache-dir -r /tmp/requirements-jobs.txt
# Download the Delta and Kafka jars once, at build time
RUN /opt/jobs-venv/bin/python -c "from pyspark.sql import SparkSession; from delta import configure_spark_with_delta_pip as c; c(SparkSession.builder.master('local[1]'), extra_packages=['org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1']).getOrCreate().stop()"
