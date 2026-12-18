FROM python:3.12-alpine
WORKDIR /app
ENV PYTHONPATH=/app/src/cluster:/app/src
COPY src/ ./src/
CMD ["python", "src/cluster/node.py"]
