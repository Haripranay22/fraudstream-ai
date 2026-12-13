# Stage 4 orchestrator (#103): the Spark image + Airflow + dbt + the loader's Kafka/Snowflake clients.
# One container runs every pipeline step exactly as `make` does by hand: spark-submit, python -m ..., dbt.
FROM apache/spark:4.0.5-scala2.13-java17-python3-ubuntu

USER root
# Airflow with its official constraints file (a tested set of dependency versions); [postgres] = metadata DB driver
ARG AIRFLOW_VERSION=3.3.2
RUN pip install --no-cache-dir "apache-airflow[postgres]==${AIRFLOW_VERSION}" \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.10.txt"
# The project's own packages (same versions as docker/spark.Dockerfile + requirements.txt)
RUN pip install --no-cache-dir pandas==2.2.3 pyarrow==17.0.0 xgboost-cpu==2.1.3 \
      dbt-core==1.11.17 dbt-snowflake==1.11.6 confluent-kafka==2.12.0 python-dotenv==1.1.1 \
      PyYAML==6.0.3 Faker==37.8.0 pytest==8.4.2
RUN mkdir -p /opt/airflow && chown spark:spark /opt/airflow
USER spark

ENV AIRFLOW_HOME=/opt/airflow \
    PYTHONPATH=/app:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip
