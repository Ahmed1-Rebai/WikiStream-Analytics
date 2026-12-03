# Spark image for the WikiStream streaming job: stock Apache Spark plus the
# three connectors (Kafka source, Cassandra sink, Elasticsearch sink) and the
# job itself. Drivers and executors run this same image.
ARG SPARK_VERSION=3.5.7

# --- connector jars, downloaded once and verified against pinned checksums ---
FROM curlimages/curl:8.11.1 AS jars
ARG SPARK_VERSION
# The curl image runs unprivileged; this throwaway stage needs to write /jars.
USER root
WORKDIR /jars
COPY jars.sha256 .
RUN set -eu; \
    maven=https://repo1.maven.org/maven2; \
    for artifact in \
      org/apache/spark/spark-sql-kafka-0-10_2.12/${SPARK_VERSION}/spark-sql-kafka-0-10_2.12-${SPARK_VERSION}.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.12/${SPARK_VERSION}/spark-token-provider-kafka-0-10_2.12-${SPARK_VERSION}.jar \
      org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
      com/datastax/spark/spark-cassandra-connector-assembly_2.12/3.5.1/spark-cassandra-connector-assembly_2.12-3.5.1.jar \
      org/elasticsearch/elasticsearch-spark-30_2.12/8.15.0/elasticsearch-spark-30_2.12-8.15.0.jar \
    ; do \
      curl --silent --show-error --fail --location --retry 5 --remote-name "$maven/$artifact"; \
    done; \
    sha256sum -c jars.sha256; \
    rm jars.sha256

# --- runtime image ---
FROM apache/spark:${SPARK_VERSION}-scala2.12-java17-python3-ubuntu AS runtime
COPY --from=jars --chown=spark:spark /jars/ /opt/spark/jars/
COPY --chown=spark:spark main.py /opt/wikistream/main.py
COPY --chown=spark:spark wikistream/ /opt/wikistream/wikistream/
# Makes the job's package importable by the driver, the executors and the tests.
ENV PYTHONPATH=/opt/wikistream \
    PYSPARK_PYTHON=python3
USER spark

# --- unit tests: `docker build --target test` fails if any test fails ---
FROM runtime AS test
USER root
RUN pip install --no-cache-dir pytest==8.3.4
USER spark
COPY --chown=spark:spark tests/ /opt/wikistream/tests/
WORKDIR /opt/wikistream
RUN PYTHONPATH=/opt/wikistream:/opt/spark/python:$(ls /opt/spark/python/lib/py4j-*-src.zip) \
    python3 -m pytest -q -p no:cacheprovider tests
