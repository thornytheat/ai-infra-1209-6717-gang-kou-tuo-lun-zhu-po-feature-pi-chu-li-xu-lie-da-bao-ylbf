FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    PTF_HOST=0.0.0.0 \
    PTF_PORT=8000 \
    PTF_DB_PATH=/app/data/port_tug_feats.sqlite3 \
    PTF_CONFIG_DIR=/app/configs \
    PTF_DATA_DIR=/app/data

WORKDIR /app

COPY pyproject.toml requirements.txt ./
COPY configs ./configs
COPY sample_data ./sample_data
COPY src ./src
COPY tests ./tests

RUN mkdir -p /app/data

EXPOSE 8000

HEALTHCHECK --interval=15s --timeout=5s --start-period=5s --retries=3 \
    CMD ["python3", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=3).read()"]

CMD ["python3", "-m", "port_tug_feats.server"]
