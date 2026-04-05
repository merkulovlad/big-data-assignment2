#!/bin/bash
set -euo pipefail

source .venv/bin/activate


# Python of the driver (/app/.venv/bin/python)
export PYSPARK_DRIVER_PYTHON=$(which python)


unset PYSPARK_PYTHON

# DOWNLOAD a.parquet or any parquet file before you run this

hdfs dfs -put -f a.parquet / && \
    rm -rf data && mkdir -p data && \
    spark-submit --driver-memory 3g --executor-memory 3g prepare_data.py && \
    echo "Putting data to hdfs" && \
    hdfs dfs -rm -r -f /data || true && \
    hdfs dfs -put data / && \
    hdfs dfs -ls /data && \
    echo "done data preparation!"
