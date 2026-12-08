# Stages 2 + 3: ingestion, transformation and orchestration (Prefect).
# The same image also runs the Prefect server (see docker-compose.yml).
FROM python:3.12-slim
WORKDIR /app
COPY pipeline/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY pipeline/pipeline/ /app/pipeline/
COPY sql/ /app/sql/
ENV SQL_DIR=/app/sql PYTHONUNBUFFERED=1 PREFECT_SERVER_ANALYTICS_ENABLED=false
CMD ["python", "-m", "pipeline.flow", "serve"]
