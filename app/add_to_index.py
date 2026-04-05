import subprocess
import sys
from collections import defaultdict
from cassandra.cluster import Cluster

CASSANDRA_HOST = "cassandra-server"
KEYSPACE = "search_engine"
TMP = "/tmp/add_to_index"


def hdfs_cat(path):
    result = subprocess.run(["hdfs", "dfs", "-cat", path], capture_output=True, text=True)
    return result.stdout.strip().splitlines()


cluster = Cluster([CASSANDRA_HOST])
session = cluster.connect(KEYSPACE)

# Insert document (sum partial doc_lens from multiple mappers)
print("Inserting document...")
lines = hdfs_cat(f"{TMP}/documents/data.txt")
doc_len_total = 0
doc_id = None
for line in lines:
    did, dl = line.split('\t')
    doc_id = did
    doc_len_total += int(dl)
session.execute("INSERT INTO documents (doc_id, doc_len) VALUES (%s, %s)", (doc_id, doc_len_total))

# Insert postings (sum partial TFs from multiple mappers)
print("Inserting postings...")
lines = hdfs_cat(f"{TMP}/postings/data.txt")
postings = defaultdict(int)
for line in lines:
    term, did, tf = line.split('\t')
    postings[(term, did)] += int(tf)
for (term, did), tf in postings.items():
    session.execute("INSERT INTO postings (term, doc_id, tf) VALUES (%s, %s, %s)", (term, did, tf))

# Update terms df (each term gets df +1 regardless of how many mappers saw it)
print("Updating terms df...")
lines = hdfs_cat(f"{TMP}/terms_df/part-*")
terms_seen = set()
for line in lines:
    term, df = line.split('\t')
    terms_seen.add(term)
for term in terms_seen:
    existing = session.execute("SELECT df FROM terms WHERE term = %s", (term,)).one()
    new_df = (existing.df if existing else 0) + 1
    session.execute("INSERT INTO terms (term, df) VALUES (%s, %s)", (term, new_df))

# Update collection stats
print("Updating collection stats...")
row = session.execute("SELECT N, avgdl FROM collection_stats WHERE collection_id = 'default'").one()
old_n = row.n
old_avgdl = row.avgdl
new_n = old_n + 1
new_avgdl = (old_avgdl * old_n + doc_len_total) / new_n
session.execute(
    "INSERT INTO collection_stats (collection_id, N, avgdl) VALUES (%s, %s, %s)",
    ("default", new_n, new_avgdl)
)
print(f"  N={new_n}, avgdl={new_avgdl}")

cluster.shutdown()
print("done updating Cassandra!")
