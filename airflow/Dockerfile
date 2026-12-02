# syntax=docker/dockerfile:1.7
#
# Airflow image with dbt installed by uv into its own virtualenv,
# so dbt's pins never fight with Airflow's. Build args come from .env.

ARG AIRFLOW_IMAGE
ARG UV_VERSION

FROM ghcr.io/astral-sh/uv:${UV_VERSION} AS uv

FROM ${AIRFLOW_IMAGE}
COPY --from=uv /uv /uvx /usr/local/bin/

ARG DBT_POSTGRES_VERSION
USER root
ENV UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=0
RUN --mount=type=cache,target=/root/.cache/uv \
    uv venv /opt/dbt-venv --python "$(command -v python)" \
 && uv pip install --python /opt/dbt-venv/bin/python "dbt-postgres==${DBT_POSTGRES_VERSION}" \
 && ln -s /opt/dbt-venv/bin/dbt /usr/local/bin/dbt \
 && dbt --version

USER airflow
