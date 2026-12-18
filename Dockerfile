FROM python:3.12-alpine
WORKDIR /app
ENV PYTHONPATH=/app/src
COPY src/ ./src/
CMD ["python", "src/node.py"]
