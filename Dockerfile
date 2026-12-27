FROM apache/airflow:2.10.5

USER airflow

RUN pip install --no-cache-dir \
    "apache-airflow==2.10.5" \
    apache-airflow-providers-amazon \
    pandas pyarrow requests

RUN pip install --no-cache-dir \
    "apache-airflow==2.10.5" \
    "openpyxl==3.1.5"