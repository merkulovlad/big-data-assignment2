#!/usr/bin/env python3
import sys

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue

    # input: doc_id<TAB>doc_len
    parts = line.split('\t')
    doc_len = parts[1]
    print(f"STATS\t{doc_len}")
