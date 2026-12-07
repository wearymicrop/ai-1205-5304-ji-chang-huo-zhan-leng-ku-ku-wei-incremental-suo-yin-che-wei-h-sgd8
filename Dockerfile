FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    APRON_EPOCH_DB=/app/data/apron_index.sqlite3 \
    APRON_POLICY_FILE=/app/configs/apron_policy.json \
    APRON_HTTP_PORT=18404

WORKDIR /app
COPY pyproject.toml requirements.txt ./
COPY configs ./configs
COPY docs ./docs
COPY sample_data ./sample_data
COPY src ./src
COPY tests ./tests

RUN mkdir -p /app/data

EXPOSE 18404

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
  CMD python3 -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:18404/healthz', timeout=2).read()"

CMD ["python3", "-m", "cold_bay_index.server", "--host", "0.0.0.0", "--port", "18404"]
