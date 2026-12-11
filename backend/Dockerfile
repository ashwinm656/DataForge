# DATAFORGE backend: FastAPI + pandas/Spark engines + ML stack.
FROM python:3.12-slim

# Java 21 for PySpark; curl for the health check
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-21-jre-headless curl procps \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 \
    PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 \
    MLFLOW_DISABLE_TELEMETRY=true DO_NOT_TRACK=true

WORKDIR /app
COPY requirements.txt ./
RUN pip install -r requirements.txt
# Azure ML MLflow tracking (azureml:// URIs): --build-arg WITH_AZURE=true
ARG WITH_AZURE=false
RUN if [ "$WITH_AZURE" = "true" ]; then pip install "azureml-mlflow>=1.57" "azure-identity>=1.17"; fi

COPY . .
RUN mkdir -p /app/data && useradd -m -u 1000 dataforge && chown -R dataforge /app
USER dataforge
EXPOSE 8001
HEALTHCHECK --interval=20s --timeout=5s --start-period=40s CMD curl -fs http://localhost:8001/api/health || exit 1
CMD ["uvicorn", "server:app", "--host", "0.0.0.0", "--port", "8001", "--workers", "1"]
