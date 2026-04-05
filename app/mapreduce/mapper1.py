#!/usr/bin/env python3
import sys
import os
import re

filepath = os.environ.get("mapreduce_map_input_file", os.environ.get("map_input_file", ""))
filename = os.path.basename(filepath)
doc_id = filename.split('_', 1)[0] if filename else "unknown"

words = []
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    words.extend(re.findall(r'[a-zA-Z]+', line.lower()))

doc_len = len(words)

tf = {}
for word in words:
    tf[word] = tf.get(word, 0) + 1

for term, count in tf.items():
    print(f"POSTING\t{term}\t{doc_id}\t{count}")

print(f"DOC\t{doc_id}\t{doc_len}")
