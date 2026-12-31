FROM python:3.12-slim-trixie

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-21-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*

RUN useradd --create-home app && mkdir -p /app /lake && chown app:app /app /lake
WORKDIR /app
COPY --chown=app:app pyproject.toml ./
COPY --chown=app:app src ./src
RUN pip install --no-cache-dir -e .
COPY --chown=app:app connect ./connect
USER app

# Download the Delta and Kafka jars now, so the container starts without Maven.
RUN python -c "from lakehouse.session import get_spark; get_spark().stop()"

ENV LAKE_PATH=/lake PYTHONUNBUFFERED=1
