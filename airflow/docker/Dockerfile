ARG AIRFLOW_BASE_IMAGE=apache/airflow:2.9.3
FROM ${AIRFLOW_BASE_IMAGE}
COPY --from=docker:27-cli /usr/local/bin/docker /usr/local/bin/docker
