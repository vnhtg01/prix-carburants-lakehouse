FROM python:3.12-slim-bookworm
# Java 17 est requis par Spark, procps par ses scripts de lancement
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements.txt requirements-pipeline.txt ./
RUN pip install --no-cache-dir -r requirements.txt
COPY src ./src
ENV PYTHONPATH=/app/src PYTHONUNBUFFERED=1
RUN useradd --create-home app
USER app
CMD ["uvicorn", "carburants.api:app", "--host", "0.0.0.0", "--port", "8000"]
