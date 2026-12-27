FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

RUN groupadd -g 10001 bot && useradd -u 10001 -g bot -M -s /usr/sbin/nologin bot

COPY requirements.txt ./
RUN pip install -r requirements.txt

COPY app ./app
COPY scripts ./scripts
COPY dashboard ./dashboard

RUN mkdir -p /app/data /app/logs && chown -R bot:bot /app/data /app/logs

USER bot

# app.main writes a status line to logs/app.log every 60 s; a stale file means the loop is stuck.
HEALTHCHECK --interval=60s --timeout=5s --start-period=120s --retries=3 \
  CMD find /app/logs/app.log -mmin -3 | grep -q . || exit 1

CMD ["python", "-m", "app.main"]
