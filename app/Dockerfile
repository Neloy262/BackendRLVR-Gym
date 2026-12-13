FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/workspace/app/src

RUN apt-get update && apt-get install -y --no-install-recommends \
    git \
    curl \
    postgresql-client \
    procps \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir \
    fastapi>=0.115.0 \
    "uvicorn[standard]>=0.32.0" \
    "sqlalchemy[asyncio]>=2.0.35" \
    asyncpg>=0.30.0 \
    "psycopg[binary]>=3.2.0" \
    alembic>=1.14.0 \
    aio-pika>=9.5.0 \
    redis>=5.2.0 \
    httpx>=0.28.0 \
    pydantic>=2.10.0 \
    pydantic-settings>=2.6.0 \
    pytest>=8.3.0 \
    pytest-asyncio>=0.24.0 \
    ruff>=0.8.0

RUN useradd -m -u 1000 agent && mkdir -p /workspace/app && chown -R agent:agent /workspace

WORKDIR /workspace/app

USER agent

CMD ["sleep", "infinity"]
