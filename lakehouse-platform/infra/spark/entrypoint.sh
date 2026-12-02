#!/bin/bash
# Starts the Spark Connect server in the foreground.
# Object-storage credentials are NOT passed on the command line (it is logged);
# both Iceberg's S3FileIO and Hadoop s3a read AWS_ACCESS_KEY_ID /
# AWS_SECRET_ACCESS_KEY from the environment via the default AWS SDK chain.
set -euo pipefail

: "${AWS_ACCESS_KEY_ID:?AWS_ACCESS_KEY_ID must be set}"
: "${AWS_SECRET_ACCESS_KEY:?AWS_SECRET_ACCESS_KEY must be set}"

exec /opt/spark/sbin/start-connect-server.sh \
  --master "${SPARK_MASTER:-local[4]}" \
  --conf spark.connect.grpc.binding.port=15002
