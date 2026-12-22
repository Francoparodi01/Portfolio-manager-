FROM python:3.12-slim@sha256:d348349087e79cfc52b4a3eda389c62ff9cee8f71f01cafb9e0f4e3e7eb70c14

ENV PLAYWRIGHT_BROWSERS_PATH=/ms-playwright

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*

RUN useradd --create-home --shell /bin/bash scraper

WORKDIR /app

COPY requirements.txt constraints.txt ./
# torch solo CPU: FinBERT corre en CPU y el wheel de PyPI trae CUDA (varios GB) que acá no se usa.
# Va antes de requirements.txt: pip lo da por satisfecho y no baja la versión con CUDA.
RUN pip install --no-cache-dir --index-url https://download.pytorch.org/whl/cpu -c constraints.txt "torch>=2.4,<3.0" \
    && pip install --no-cache-dir -c constraints.txt -r requirements.txt

COPY requirements-analytics.txt .
RUN pip install --no-cache-dir -c constraints.txt -r requirements-analytics.txt

RUN apt-get update && apt-get install -y \
    libglib2.0-0 \
    libnss3 \
    libnspr4 \
    libdbus-1-3 \
    libatk1.0-0 \
    libatk-bridge2.0-0 \
    libcups2 \
    libdrm2 \
    libxkbcommon0 \
    libxcomposite1 \
    libxdamage1 \
    libxrandr2 \
    libgbm1 \
    libxfixes3 \
    libxext6 \
    libx11-6 \
    libasound2 \
    libpangocairo-1.0-0 \
    libcairo2 \
    libpango-1.0-0 \
    libexpat1 \
    fonts-unifont \
    fonts-liberation \
    && rm -rf /var/lib/apt/lists/*

RUN playwright install chromium

# Own layer after the heavy ones: changing it does not reinstall torch or chromium.
COPY requirements-agent.txt .
RUN pip install --no-cache-dir -c constraints.txt -r requirements-agent.txt

ARG CODE_VERSION=unknown
ENV CODE_VERSION=${CODE_VERSION}

COPY . .

# Fail the image build instead of silently shipping an ungrounded agent.
RUN test -f /app/AGENTS.md \
    && test -f /app/docs/agent/quantia-semantics.md \
    && test -f /app/docs/agent/quantia-data-model.md

# ── directorios de runtime ─────────────────────
RUN mkdir -p /app/screenshots /app/logs /app/secrets /app/.cache/huggingface /app/outputs/backtests \
    /app/output/fund-shadow \
    && mkdir -p /tmp/cocos_mfa \
    && chmod 777 /tmp/cocos_mfa \
    && chown -R scraper:scraper /app \
    && chmod 700 /app/secrets

USER scraper

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    HEADLESS=true \
    SCREENSHOT_DIR=/app/screenshots \
    LOG_DIR=/app/logs \
    HF_HOME=/app/.cache/huggingface

CMD ["python", "-m", "src.scheduler.runner"]
