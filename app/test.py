import subprocess
import re
from cassandra.cluster import Cluster

CASSANDRA_HOST = "cassandra-server"
KEYSPACE = "search_engine"
DOC_FILE = "document_to_add/111111111122223333_macbook_wiki.txt"
DOC_ID = "111111111122223333"
TERM = "macbook"


def get_session():
    cluster = Cluster([CASSANDRA_HOST])
    session = cluster.connect(KEYSPACE)
    return cluster, session


def compute_doc_stats(filepath):
    """Replicate mapper1.py tokenization to compute exact tf and doc_len."""
    words = []
    with open(filepath) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            words.extend(re.findall(r'[a-zA-Z]+', line.lower()))
    doc_len = len(words)
    tf = {}
    for w in words:
        tf[w] = tf.get(w, 0) + 1
    return doc_len, tf


def get_collection_stats(session):
    row = session.execute(
        "SELECT N, avgdl FROM collection_stats WHERE collection_id = 'default'"
    ).one()
    return row.n, row.avgdl


def get_term_df(session, term):
    row = session.execute("SELECT df FROM terms WHERE term = %s", (term,)).one()
    return row.df if row else 0


def get_posting(session, term, doc_id):
    row = session.execute(
        "SELECT tf FROM postings WHERE term = %s AND doc_id = %s", (term, doc_id)
    ).one()
    return row.tf if row else None


def get_doc(session, doc_id):
    row = session.execute(
        "SELECT doc_id, doc_len FROM documents WHERE doc_id = %s", (doc_id,)
    ).one()
    return row


# Compute expected values from the document file
expected_doc_len, expected_tf = compute_doc_stats(DOC_FILE)
print(f"EXPECTED: doc_len={expected_doc_len}")
print(f"EXPECTED: tf(macbook)={expected_tf.get('macbook', 0)}, tf(apple)={expected_tf.get('apple', 0)}")

# Before adding the document
cluster, session = get_session()

old_n, old_avgdl = get_collection_stats(session)
old_macbook_df = get_term_df(session, TERM)
old_apple_df = get_term_df(session, "apple")

print(f"BEFORE: N={old_n}, avgdl={old_avgdl}")
print(f"BEFORE: df(macbook)={old_macbook_df}, df(apple)={old_apple_df}")

# Verify the document is not yet in the index
assert get_doc(session, DOC_ID) is None, f"Document {DOC_ID} already exists before add_to_index!"

cluster.shutdown()

# Run add_to_index.sh
print("\nRunning add_to_index.sh ...")
result = subprocess.run(
    ["bash", "add_to_index.sh", "document_to_add/111111111122223333_macbook_wiki.txt"],
    capture_output=True, text=True
)
print(result.stdout)
if result.returncode != 0:
    print("STDERR:", result.stderr)
    raise RuntimeError(f"add_to_index.sh failed with code {result.returncode}")

# After adding the document
cluster, session = get_session()

new_n, new_avgdl = get_collection_stats(session)
new_macbook_df = get_term_df(session, TERM)
new_apple_df = get_term_df(session, "apple")
macbook_tf = get_posting(session, TERM, DOC_ID)
doc = get_doc(session, DOC_ID)

print(f"\nAFTER: N={new_n}, avgdl={new_avgdl}")
print(f"AFTER: df(macbook)={new_macbook_df}, df(apple)={new_apple_df}")
print(f"AFTER: tf(macbook, {DOC_ID})={macbook_tf}")
print(f"AFTER: doc_len={doc.doc_len}")

# Assertions

# N should increase by 1
assert new_n == old_n + 1, f"Expected N={old_n + 1}, got {new_n}"

# avgdl should be recomputed: (old_avgdl * old_n + new_doc_len) / new_n
expected_avgdl = (old_avgdl * old_n + doc.doc_len) / new_n
assert abs(new_avgdl - expected_avgdl) < 1e-6, f"Expected avgdl={expected_avgdl}, got {new_avgdl}"

# df for "macbook" should increase by 1 (term appears in the new doc)
assert new_macbook_df == old_macbook_df + 1, \
    f"Expected df(macbook)={old_macbook_df + 1}, got {new_macbook_df}"

# df for "apple" should increase by 1
assert new_apple_df == old_apple_df + 1, \
    f"Expected df(apple)={old_apple_df + 1}, got {new_apple_df}"

# tf(macbook) should match exactly what we computed from the file
assert macbook_tf == expected_tf["macbook"], \
    f"Expected tf(macbook)={expected_tf['macbook']}, got {macbook_tf}"

# tf(apple) should match exactly
apple_tf = get_posting(session, "apple", DOC_ID)
assert apple_tf == expected_tf["apple"], \
    f"Expected tf(apple)={expected_tf['apple']}, got {apple_tf}"

# doc_len should match exactly
assert doc.doc_len == expected_doc_len, \
    f"Expected doc_len={expected_doc_len}, got {doc.doc_len}"

cluster.shutdown()

print("\nAll assertions passed!")
