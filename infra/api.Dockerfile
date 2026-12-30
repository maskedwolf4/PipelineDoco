# API and worker, built from the project folder: docker build -f infra/api.Dockerfile .
# Not built yet, see docs/plans/phase-5.md, section 9.
FROM ghcr.io/astral-sh/uv:0.12.23@sha256:61d393e44e249f2e4b526b6c7ddcecce245946826e608e11c93ad4f5bba55b21 AS uv

FROM python:3.12-slim-bookworm@sha256:632b142d1919e68b62ff253ce73cec78dc0ea7ae7809f096f50e36311ac3d0b2
# The agent reads models and tests its patches through git.
RUN apt-get update && apt-get install -y --no-install-recommends git && rm -rf /var/lib/apt/lists/*
COPY --from=uv /uv /usr/local/bin/uv
RUN useradd --create-home doco && install -d -o doco /app
USER doco
WORKDIR /app
ENV UV_PYTHON_DOWNLOADS=never UV_LINK_MODE=copy PYTHONUNBUFFERED=1 PATH=/app/.venv/bin:$PATH

COPY --chown=doco pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project --no-cache

COPY --chown=doco .git .git
COPY --chown=doco evals evals
COPY --chown=doco knowledge knowledge
COPY --chown=doco pipeline pipeline
COPY --chown=doco src src
RUN uv sync --frozen --no-dev --no-cache

# The embedding models and the public taxi data, so that a new task does not download them.
RUN python -c "from pipelinedoco.adapters import qdrant, warehouse; qdrant.embed(['warm up'], query=True); warehouse.prepare_clean()"

CMD ["doco", "serve", "--host", "0.0.0.0"]
