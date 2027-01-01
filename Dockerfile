# Matches AWS Glue 5.0: Python 3.11, Java 17, Spark 3.5.4, Iceberg 1.7.1.
FROM python:3.11-slim-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PIP_NO_CACHE_DIR=1

RUN useradd --create-home --uid 1000 app && mkdir /app && chown app:app /app
WORKDIR /app

# Dependencies first, so code changes don't reinstall Spark.
COPY pyproject.toml ./
RUN pip install --upgrade "pip>=25.1" && pip install --group dev --group spark

# Spark loads every jar in this directory.
ADD --checksum=sha256:cdf7357865d8d91764e0f147a2d76bc3e1e2b8792ddc0d3be329b3d34aaf218c --chmod=644 \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.7.1/iceberg-spark-runtime-3.5_2.12-1.7.1.jar \
    /usr/local/lib/python3.11/site-packages/pyspark/jars/

COPY --chown=app:app . .
RUN pip install --no-deps -e .

USER app
CMD ["shiptrack", "--help"]
