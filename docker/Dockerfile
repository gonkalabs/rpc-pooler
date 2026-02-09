# =============================================================================
# gonka.gg rpc pooler
# =============================================================================

# --- Base: shared Python + deps ---
FROM python:3.12-slim AS base

LABEL maintainer="GonkaLabs"
LABEL description="RPC Pooler — Chain-agnostic RPC node pool"

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt


# --- Test: run tests inside Docker ---
FROM base AS test

COPY requirements-dev.txt .
RUN pip install --no-cache-dir -r requirements-dev.txt

COPY src/ src/
COPY tests/ tests/
COPY pyproject.toml .

CMD ["pytest", "-v", "--tb=short"]


# --- Runtime: production image ---
FROM base AS runtime

COPY src/ src/
COPY config/ /etc/rpc-pooler/

ENV RPC_POOLER_CONFIG=/etc/rpc-pooler/config.yaml
ENV RPC_POOLER_CHAINS_DIR=/etc/rpc-pooler/chains
ENV REDIS_URL=redis://redis:6379/0

EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD python -c "import httpx; httpx.get('http://localhost:8080/admin/health', timeout=5).raise_for_status()"

CMD ["python", "-m", "src.main", "--config", "/etc/rpc-pooler/config.yaml", "--chains-dir", "/etc/rpc-pooler/chains"]
