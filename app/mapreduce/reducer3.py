#!/usr/bin/env python3
import sys

total_len = 0
num_docs = 0

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue

    _, doc_len = line.split('\t')
    total_len += int(doc_len)
    num_docs += 1

avgdl = total_len / num_docs if num_docs > 0 else 0
print(f"N\t{num_docs}")
print(f"avgdl\t{avgdl}")
