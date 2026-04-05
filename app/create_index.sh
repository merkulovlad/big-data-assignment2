#!/bin/bash

INPUT_PATH=${1:-/data}
INDEXER=/indexer
TMP=/tmp/indexer

STREAMING_JAR=$(find /usr/local/hadoop/share/hadoop/tools/lib/ -name "hadoop-streaming*.jar" 2>/dev/null | head -1)

echo "Creating index from: $INPUT_PATH" && \
    hdfs dfs -rm -r -f $INDEXER && \
    hdfs dfs -rm -r -f $TMP && \

# Pipeline 1: Tokenize, compute TF and doc lengths
echo "Pipeline 1: Tokenize, compute TF and doc lengths" && \
    hadoop jar $STREAMING_JAR \
        -input $INPUT_PATH \
        -output $TMP/pipeline1 \
        -mapper "python3 mapper1.py" \
        -reducer "python3 reducer1.py" \
        -file mapreduce/mapper1.py \
        -file mapreduce/reducer1.py && \

# Separate POSTING and DOC lines
echo "Separating postings and documents" && \
    hdfs dfs -cat $TMP/pipeline1/part-* | grep "^POSTING" | sed 's/^POSTING\t//' | hdfs dfs -put - $INDEXER/postings/data.txt && \
    hdfs dfs -cat $TMP/pipeline1/part-* | grep "^DOC" | sed 's/^DOC\t//' | hdfs dfs -put - $INDEXER/documents/data.txt && \

# Pipeline 2: Compute document frequencies
echo "Pipeline 2: Compute document frequencies" && \
    hadoop jar $STREAMING_JAR \
        -input $INDEXER/postings \
        -output $INDEXER/terms_df \
        -mapper "python3 mapper2.py" \
        -reducer "python3 reducer2.py" \
        -file mapreduce/mapper2.py \
        -file mapreduce/reducer2.py && \

# Pipeline 3: Compute corpus stats (N and avgdl)
echo "Pipeline 3: Compute corpus stats" && \
    hadoop jar $STREAMING_JAR \
        -input $INDEXER/documents \
        -output $INDEXER/stats \
        -mapper "python3 mapper3.py" \
        -reducer "python3 reducer3.py" \
        -file mapreduce/mapper3.py \
        -file mapreduce/reducer3.py && \

    echo "Indexing complete" && \
    hdfs dfs -ls $INDEXER/postings && \
    hdfs dfs -ls $INDEXER/documents && \
    hdfs dfs -ls $INDEXER/terms_df && \
    hdfs dfs -ls $INDEXER/stats && \
    echo "done indexing!"
