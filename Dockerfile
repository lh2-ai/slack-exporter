FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    DATA_DIR=/data \
    PORT=8781 \
    BIND=0.0.0.0 \
    CONTAINER_BIND_OK=1

RUN useradd --create-home --uid 10001 app && mkdir /data && chown app /data
WORKDIR /app
COPY slack_full_export.py app.py index.html ./
USER app

EXPOSE 8781
HEALTHCHECK --interval=30s --timeout=3s CMD python -c "import urllib.request,os;urllib.request.urlopen('http://127.0.0.1:'+os.environ['PORT']+'/healthz')" || exit 1
CMD ["python", "app.py"]
