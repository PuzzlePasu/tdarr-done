FROM python:3.13-alpine
WORKDIR /app
COPY app/ /app/
ENV DATA_DIR=/data PORT=8095 PYTHONUNBUFFERED=1
VOLUME /data
EXPOSE 8095
HEALTHCHECK --interval=60s --timeout=5s CMD wget -qO- "http://127.0.0.1:$PORT/api/state" >/dev/null || exit 1
CMD ["python", "server.py"]
