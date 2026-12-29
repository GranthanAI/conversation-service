# --- Build Stage ---
FROM python:3.12-slim AS builder

WORKDIR /build

# Install system compilation packages if needed
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    libev-dev \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .

# Install dependencies into virtualenv
RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"
RUN pip install --no-cache-dir -r requirements.txt

# --- Final Production Stage ---
FROM python:3.12-slim AS runner

WORKDIR /app

# Install runtime event libs
RUN apt-get update && apt-get install -y --no-install-recommends \
    libev4 \
    libpango-1.0-0 libpangoft2-1.0-0 fonts-dejavu-core \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --create-home app

COPY --from=builder /opt/venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"
ARG GIT_SHA=""
ENV PYTHONUNBUFFERED=1 \
    SENTRY_RELEASE=${GIT_SHA}

# Copy project source files
COPY app/ ./app/
# First-time setup runs from this image too (README "First-time setup in a container")
COPY alembic.ini ./
COPY scripts/__init__.py scripts/apply_schema.py ./scripts/

# Not root. The app writes only under /tmp (renders, exports); the home directory holds the font cache.
USER app

EXPOSE 8000

# Run entrypoint target main
# FORWARDED_ALLOW_IPS: comma-separated proxy IPs/CIDRs whose X-Forwarded-* headers are trusted (the gateway / LB).
CMD ["sh", "-c", "exec uvicorn app.main:app --host 0.0.0.0 --port 8000 --proxy-headers --forwarded-allow-ips ${FORWARDED_ALLOW_IPS:-127.0.0.1}"]
