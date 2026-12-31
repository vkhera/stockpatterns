ARG PYTHON_IMAGE=python:3.11-slim-bookworm
FROM ${PYTHON_IMAGE}

ARG INSTALL_PLAYWRIGHT=false

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

# Install system dependencies for cron, chromium (playwright), and other build tools
RUN apt-get update && apt-get install -y --no-install-recommends \
    cron \
    curl \
    gcc \
    libffi-dev \
    libssl-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Copy requirements first for layer caching
COPY requirements.txt .

RUN pip install -r requirements.txt

# Install Playwright browsers only when needed (better portability/smaller default image)
RUN if [ "$INSTALL_PLAYWRIGHT" = "true" ]; then \
            python -m playwright install chromium --with-deps; \
        else \
            echo "Skipping Playwright browser install (INSTALL_PLAYWRIGHT=false)"; \
        fi

# Copy all Python source files — config.json is intentionally excluded
COPY *.py ./

# Create the output directory (host volume will be mounted here at runtime)
RUN mkdir -p /app/output /app/logs

# Copy the cron job definition and entrypoint
COPY docker/crontab /etc/cron.d/stockpatterns
COPY docker/entrypoint.sh /entrypoint.sh

# Normalize Windows checkouts and fix cron file permissions
RUN sed -i 's/\r$//' /etc/cron.d/stockpatterns /entrypoint.sh \
    && chmod 0644 /etc/cron.d/stockpatterns \
    && chmod +x /entrypoint.sh

# Expose the ETF performance service port
EXPOSE 8000

ENTRYPOINT ["/entrypoint.sh"]
