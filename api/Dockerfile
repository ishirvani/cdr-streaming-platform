FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1
ENV PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

RUN apt-get update     && apt-get upgrade -y     && rm -rf /var/lib/apt/lists/*

COPY api/requirements-runtime.lock /tmp/requirements.lock

RUN python -m pip install --no-cache-dir     -r /tmp/requirements.lock     && python -m pip check     && python -m pip uninstall -y pip     && rm /tmp/requirements.lock

RUN groupadd -g 10001 cdr     && useradd -u 10001 -g 10001 cdr

COPY --chown=10001:10001 api /app/api

USER 10001:10001

ENV PYTHONPATH=/app/api

EXPOSE 8080

CMD ["python","-m","uvicorn","app.main:app","--app-dir","api","--host","0.0.0.0","--port","8080"]
