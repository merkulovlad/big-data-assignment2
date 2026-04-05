#!/bin/bash

source .venv/bin/activate

echo "Storing index to Cassandra" && \
    python3 app.py && \
    echo "done storing index!"
