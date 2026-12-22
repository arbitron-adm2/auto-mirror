FROM python:3.12-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    proxychains4 \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src/ ./src/
COPY pyproject.toml README.md ./
COPY docker-entrypoint.sh /app/docker-entrypoint.sh

RUN pip install --no-cache-dir --no-deps -e . && \
    chmod +x /app/docker-entrypoint.sh && \
    mkdir -p /app/data /app/sessions /app/logs

ENTRYPOINT ["/app/docker-entrypoint.sh"]
CMD ["auto-mirror", "mirror", "run", "--all"]
