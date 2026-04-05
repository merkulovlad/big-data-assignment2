#!/bin/bash

if [ -z "$1" ]; then
    echo "Usage: bash add_to_index.sh <path_to_file>"
    exit 1
fi

FILE_PATH=$1
FILENAME=$(basename "$FILE_PATH")
TMP=/tmp/add_to_index

STREAMING_JAR=$(find /usr/local/hadoop/share/hadoop/tools/lib/ -name "hadoop-streaming*.jar" 2>/dev/null | head -1)

source .venv/bin/activate

echo "Adding $FILENAME to index"

# Clean temporary HDFS paths from previous runs
(hdfs dfs -rm -r -f /tmp/new_doc || true) && \
    (hdfs dfs -rm -r -f $TMP || true) && \

# Put file to HDFS
hdfs dfs -mkdir -p /tmp/new_doc && \
    hdfs dfs -put -f "$FILE_PATH" /tmp/new_doc/ && \

# Run pipeline 1 on the new file
hadoop jar $STREAMING_JAR \
    -input /tmp/new_doc/$FILENAME \
    -output $TMP/pipeline1 \
    -mapper "python3 mapper1.py" \
    -reducer "python3 reducer1.py" \
    -file mapreduce/mapper1.py \
    -file mapreduce/reducer1.py && \

# Separate postings and documents
hdfs dfs -mkdir -p $TMP/postings $TMP/documents && \
hdfs dfs -cat $TMP/pipeline1/part-* | grep "^POSTING" | sed 's/^POSTING\t//' | hdfs dfs -put - $TMP/postings/data.txt && \
    hdfs dfs -cat $TMP/pipeline1/part-* | grep "^DOC" | sed 's/^DOC\t//' | hdfs dfs -put - $TMP/documents/data.txt && \

# Run pipeline 2 on postings
hadoop jar $STREAMING_JAR \
    -input $TMP/postings \
    -output $TMP/terms_df \
    -mapper "python3 mapper2.py" \
    -reducer "python3 reducer2.py" \
    -file mapreduce/mapper2.py \
    -file mapreduce/reducer2.py && \

# Insert into Cassandra
python3 add_to_index.py && \

# Also add file to main data folder
hdfs dfs -put -f "$FILE_PATH" /data/ && \
    echo "done adding $FILENAME to index!"
