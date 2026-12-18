FROM python:3.12-alpine
WORKDIR /app
ENV PYTHONPATH=/app/src/cluster:/app/src

RUN apk add --no-cache docker-cli docker-cli-compose && \
    pip install --no-cache-dir fastapi uvicorn websockets

COPY src/cluster/verifier.py /app/src/cluster/verifier.py
COPY src/dashboard /app/src/dashboard

EXPOSE 8080
CMD ["python", "src/dashboard/server.py"]
