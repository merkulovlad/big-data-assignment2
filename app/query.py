import math
import re
import sys

from cassandra.cluster import Cluster
from pyspark import SparkConf, SparkContext

CASSANDRA_HOST = "cassandra-server"
KEYSPACE = "search_engine"


def get_cassandra_session():
    cluster = Cluster([CASSANDRA_HOST])
    session = cluster.connect(KEYSPACE)
    return cluster, session


def main():
    query = " ".join(sys.argv[1:])
    query_terms = re.findall(r"[a-zA-Z]+", query.lower())

    print(f"Query: {query}")
    print(f"Terms: {query_terms}")

    # Read collection stats from Cassandra
    cluster, session = get_cassandra_session()
    row = session.execute(
        "SELECT N, avgdl FROM collection_stats WHERE collection_id = 'default'"
    ).one()
    N = row.n
    avgdl = row.avgdl

    # Read df for query terms
    term_df = {}
    for term in set(query_terms):
        row = session.execute("SELECT df FROM terms WHERE term = %s", (term,)).one()
        if row:
            term_df[term] = row.df

    # Read postings for query terms
    postings = []
    for term in set(query_terms):
        if term not in term_df:
            continue
        rows = session.execute(
            "SELECT term, doc_id, tf FROM postings WHERE term = %s", (term,)
        )
        for row in rows:
            postings.append((row.term, row.doc_id, row.tf))

    # Read all documents
    doc_rows = session.execute("SELECT doc_id, doc_len, title FROM documents")
    doc_data = {row.doc_id: (row.doc_len, row.title or "") for row in doc_rows}
    doc_lens = {doc_id: data[0] for doc_id, data in doc_data.items()}

    cluster.shutdown()

    if not postings:
        print("No matching documents found")
        sys.exit(0)

    # BM25 parameters
    k1 = 1.2
    b = 0.75

    # Broadcast variables
    conf = SparkConf().setAppName("BM25 Search")
    sc = SparkContext(conf=conf)

    bc_term_df = sc.broadcast(term_df)
    bc_doc_lens = sc.broadcast(doc_lens)
    bc_N = sc.broadcast(N)
    bc_avgdl = sc.broadcast(avgdl)
    bc_k1 = sc.broadcast(k1)
    bc_b = sc.broadcast(b)

    # Create RDD from postings: (term, doc_id, tf)
    postings_rdd = sc.parallelize(postings)

    # Compute BM25 score per (term, doc_id)
    def compute_bm25(record):
        term, doc_id, tf = record
        df = bc_term_df.value.get(term, 0)
        doc_len = bc_doc_lens.value.get(doc_id, 0)
        n = bc_N.value
        avgdl_val = bc_avgdl.value
        k = bc_k1.value
        b_val = bc_b.value

        idf = math.log(n / df)
        tf_norm = ((k + 1) * tf) / (
            k * ((1 - b_val) + b_val * doc_len / avgdl_val) + tf
        )
        return (doc_id, idf * tf_norm)

    # Sum BM25 scores per document, get top 10
    scores = (
        postings_rdd.map(compute_bm25)
        .reduceByKey(lambda a, b: a + b)
        .sortBy(lambda x: x[1], ascending=False)
        .take(10)
    )

    sc.stop()

    print("\nTop 10 relevant documents:")
    print(f"{'Rank':<6}{'Doc ID':<12}{'Score':<12}{'Title'}")
    print("-" * 80)
    for rank, (doc_id, score) in enumerate(scores, 1):
        title = doc_data.get(doc_id, (0, ""))[1]
        print(f"{rank:<6}{doc_id:<12}{score:<12.4f}{title}")


if __name__ == "__main__":
    main()
