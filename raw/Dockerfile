FROM python:3.14-slim

COPY --from=ghcr.io/astral-sh/uv:0.13.1 /uv /uvx /bin/

WORKDIR /app

RUN apt-get update && apt-get install -y \
    git \
    curl \
    && rm -rf /var/lib/apt/lists/*

# No log buffering
ENV PYTHONUNBUFFERED=1

WORKDIR /app/service

COPY pyproject.toml uv.lock ./

# Install exactly what uv.lock pins; --locked fails the build if
# pyproject.toml changed without re-running `uv lock`
RUN uv export --locked --no-dev --no-emit-project -o requirements.txt \
    && uv pip install --system -r requirements.txt

COPY . /app/service

RUN uv pip install --system --no-deps .

CMD ["sh", "-c", "gunicorn raw-data-service.main:app --workers ${GUNICORN_WORKERS:-8} --worker-class uvicorn.workers.UvicornWorker --backlog 8192 --bind 0.0.0.0:${PORT:-8001} --timeout ${GUNICORN_TIMEOUT:-120}"]
