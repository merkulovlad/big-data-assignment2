#!/bin/bash
set -euo pipefail

# Start ssh server
service ssh restart 

# Starting the services
bash start-services.sh

# Creating a virtual environment
python3 -m venv .venv
source .venv/bin/activate

# Install any packages
pip install -r requirements.txt  

# Package the virtual env.
rm -f .venv.tar.gz
venv-pack -o .venv.tar.gz

# Collect data
bash prepare_data.sh


# Run the indexer
bash index.sh

# Run the ranker
bash search.sh "Russia is great"
bash search.sh "apple is best"

# Test adding a document to the index
python3 test.py

# Search for the newly added document
bash search.sh "macbook unibody polycarbonate aluminum"
