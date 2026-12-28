FROM apache/airflow:3.4.0-python3.12

# Spark 4 requires Java 17 or later.
COPY --from=eclipse-temurin:17-jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk

USER root
RUN mkdir -p /opt/pipeline /opt/transit && chown airflow:0 /opt/pipeline /opt/transit
USER airflow

COPY requirements.txt /tmp/pipeline-requirements.txt
RUN python -m venv /opt/pipeline \
    && /opt/pipeline/bin/pip install --no-cache-dir -r /tmp/pipeline-requirements.txt
