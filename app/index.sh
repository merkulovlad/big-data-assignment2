#!/bin/bash

INPUT_PATH=${1:-/data}

echo "Starting indexing pipeline" && \
    bash create_index.sh $INPUT_PATH && \
    bash store_index.sh && \
    echo "done indexing and storing!"
