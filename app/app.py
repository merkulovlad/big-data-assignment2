import subprocess
from cassandra.cluster import Cluster

CASSANDRA_HOST = "cassandra-server"
KEYSPACE = "search_engine"
INDEXER = "/indexer"


def hdfs_cat(path):
    result = subprocess.run(["hdfs", "dfs", "-cat", path], capture_output=True, text=True)
    return result.stdout.strip().splitlines()


cluster = Cluster([CASSANDRA_HOST])
session = cluster.connect()

# Create keyspace and tables
session.execute(f"""
    CREATE KEYSPACE IF NOT EXISTS {KEYSPACE}
    WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': 1}}
""")
session.set_keyspace(KEYSPACE)

session.execute("CREATE TABLE IF NOT EXISTS documents (doc_id text PRIMARY KEY, doc_len int, title text)")
session.execute("CREATE TABLE IF NOT EXISTS postings (term text, doc_id text, tf int, PRIMARY KEY ((term), doc_id))")
session.execute("CREATE TABLE IF NOT EXISTS terms (term text PRIMARY KEY, df int)")
session.execute("CREATE TABLE IF NOT EXISTS collection_stats (collection_id text PRIMARY KEY, N bigint, avgdl double)")

# Build doc_id -> title mapping from HDFS filenames
def get_hdfs_filenames():
    result = subprocess.run(["hdfs", "dfs", "-ls", "/data"], capture_output=True, text=True)
    titles = {}
    for line in result.stdout.strip().splitlines():
        parts = line.split()
        if not parts or not parts[-1].endswith(".txt"):
            continue
        fname = parts[-1].split("/")[-1].replace(".txt", "")
        doc_id = fname.split("_", 1)[0]
        title = fname.split("_", 1)[1].replace("_", " ") if "_" in fname else ""
        titles[doc_id] = title
    return titles

doc_titles = get_hdfs_filenames()

# Load documents
print("Loading documents...")
lines = hdfs_cat(f"{INDEXER}/documents/data.txt")
for line in lines:
    doc_id, doc_len = line.split('\t')
    title = doc_titles.get(doc_id, "")
    session.execute("INSERT INTO documents (doc_id, doc_len, title) VALUES (%s, %s, %s)", (doc_id, int(doc_len), title))
print(f"  Loaded {len(lines)} documents")

# Load postings
print("Loading postings...")
lines = hdfs_cat(f"{INDEXER}/postings/data.txt")
for line in lines:
    term, doc_id, tf = line.split('\t')
    session.execute("INSERT INTO postings (term, doc_id, tf) VALUES (%s, %s, %s)", (term, doc_id, int(tf)))
print(f"  Loaded {len(lines)} postings")

# Load terms_df
print("Loading terms...")
lines = hdfs_cat(f"{INDEXER}/terms_df/part-*")
for line in lines:
    term, df = line.split('\t')
    session.execute("INSERT INTO terms (term, df) VALUES (%s, %s)", (term, int(df)))
print(f"  Loaded {len(lines)} terms")

# Load collection stats
print("Loading collection stats...")
lines = hdfs_cat(f"{INDEXER}/stats/part-*")
stats = {}
for line in lines:
    key, value = line.split('\t')
    stats[key] = value
session.execute(
    "INSERT INTO collection_stats (collection_id, N, avgdl) VALUES (%s, %s, %s)",
    ("default", int(stats["N"]), float(stats["avgdl"]))
)
print(f"  N={stats['N']}, avgdl={stats['avgdl']}")

cluster.shutdown()
print("done storing index!")
