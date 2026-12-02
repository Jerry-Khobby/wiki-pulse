# syntax=docker/dockerfile:1.7
#
# Shared multi-stage build for the Python data services (ingestor, consumer),
# installed from the uv workspace lock file. Build args come from .env through
# docker-compose.yml. Standalone:
#   docker build --build-arg SERVICE=ingestor --build-arg PORT=8081 \
#     --build-arg PYTHON_VERSION=3.12 --build-arg UV_VERSION=0.9.22 .

ARG PYTHON_VERSION
ARG UV_VERSION

FROM ghcr.io/astral-sh/uv:${UV_VERSION} AS uv

# ---------------------------------------------------------------- build
FROM python:${PYTHON_VERSION}-slim AS build
COPY --from=uv /uv /uvx /bin/

ARG SERVICE
RUN test -n "$SERVICE" || (echo "SERVICE build arg is required (ingestor|consumer)" && false)

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=0

WORKDIR /app

# Dependencies first, so they stay cached until the lock file changes
COPY pyproject.toml uv.lock ./
COPY ingestor/pyproject.toml ingestor/pyproject.toml
COPY consumer/pyproject.toml consumer/pyproject.toml
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --package "wiki-pulse-${SERVICE}" --no-install-workspace

# Then the service itself, installed non-editable into the venv
COPY ${SERVICE}/ ${SERVICE}/
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --package "wiki-pulse-${SERVICE}" --no-editable

# ---------------------------------------------------------------- runtime
FROM python:${PYTHON_VERSION}-slim
ARG SERVICE
ARG PORT

RUN useradd --system --uid 10001 --no-create-home app
COPY --from=build --chown=app:app /app/.venv /app/.venv

ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    SERVICE=${SERVICE} \
    PORT=${PORT}

USER app
EXPOSE ${PORT}
CMD ["sh", "-c", "exec \"$SERVICE\""]
