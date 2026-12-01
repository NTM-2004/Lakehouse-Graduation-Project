FROM apache/airflow:2.9.3

# B-006: Image Airflow cài sẵn dbt-dremio và Docker CLI | Owner: Minh | Reviewer: Hoàng
USER root

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        curl \
        ca-certificates \
        docker.io \
        git && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

USER airflow

COPY airflow/requirements.txt /opt/airflow/requirements.txt
RUN pip install --no-cache-dir -r /opt/airflow/requirements.txt
