# Spark Connect server: a long-running Spark driver that pipeline tasks talk to
# over gRPC (sc://spark:15002). Jobs ship only a logical plan, so the Airflow
# workers stay light and do not need a JVM.
FROM apache/spark:4.1.4-java21-python3

ARG ICEBERG_VERSION=1.12.0
ARG HADOOP_VERSION=3.4.2
# Iceberg 1.12 is built against AWS SDK 2.54.x; hadoop-aws 3.4.x runs fine on it
ARG AWS_SDK_VERSION=2.54.17
ARG POSTGRES_JDBC_VERSION=42.7.15
ARG MAVEN=https://repo1.maven.org/maven2

USER root
RUN set -eux; cd /opt/spark/jars; \
    for url in \
      "$MAVEN/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/$ICEBERG_VERSION/iceberg-spark-runtime-4.1_2.13-$ICEBERG_VERSION.jar" \
      "$MAVEN/org/apache/hadoop/hadoop-aws/$HADOOP_VERSION/hadoop-aws-$HADOOP_VERSION.jar" \
      "$MAVEN/software/amazon/awssdk/bundle/$AWS_SDK_VERSION/bundle-$AWS_SDK_VERSION.jar" \
      "$MAVEN/org/postgresql/postgresql/$POSTGRES_JDBC_VERSION/postgresql-$POSTGRES_JDBC_VERSION.jar" ; do \
      curl -fsSLO "$url"; \
    done; \
    chown spark:spark /opt/spark/jars/*.jar; \
    mkdir -p /opt/spark/work /tmp/spark-events && chown -R spark:spark /opt/spark/work /tmp/spark-events

COPY --chown=spark:spark spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY --chown=spark:spark entrypoint.sh /opt/lakehouse/entrypoint.sh
RUN chmod 0755 /opt/lakehouse/entrypoint.sh

USER spark
ENV SPARK_NO_DAEMONIZE=true
EXPOSE 15002 4040
ENTRYPOINT ["/opt/lakehouse/entrypoint.sh"]
