"""
BM25 search: query from argv (recommended for spark-submit) or stdin; ScyllaDB + PySpark RDD.
"""
import math
import os
import re
import sys

from cassandra.cluster import Cluster
from pyspark.sql import SparkSession

WORD_RE = re.compile(r"[A-Za-z0-9]+", re.UNICODE)

K1 = float(os.environ.get("BM25_K1", "1.0"))
B = float(os.environ.get("BM25_B", "0.75"))

SCYLLA_HOSTS = os.environ.get("SCYLLA_HOST", "scylla-server").split(",")
SCYLLA_PORT = int(os.environ.get("SCYLLA_PORT", "9042"))
KEYSPACE = "search_engine"


def tokenize(text: str):
    return [m.group(0).lower() for m in WORD_RE.finditer(text or "")]


def parse_postings(postings: str):
    """'doc1:3|doc2:1' -> {doc1:3, doc2:1}"""
    out = {}
    if not postings:
        return out
    for chunk in postings.split("|"):
        if not chunk or ":" not in chunk:
            continue
        doc_id, tf_s = chunk.split(":", 1)
        out[doc_id] = int(tf_s)
    return out


def fetch_corpus(session):
    row = session.execute(
        f"SELECT n, dl_avg FROM {KEYSPACE}.corpus_stats WHERE id = %s", ("global",)
    ).one()
    if row is None:
        raise RuntimeError("corpus_stats missing; run index.sh first.")
    return int(row.n), float(row.dl_avg)


def fetch_doc_len(session, doc_id: str) -> int:
    row = session.execute(
        f"SELECT doc_len FROM {KEYSPACE}.documents WHERE doc_id = %s", (doc_id,)
    ).one()
    return int(row.doc_len) if row else 0


def fetch_title(session, doc_id: str) -> str:
    row = session.execute(
        f"SELECT title FROM {KEYSPACE}.documents WHERE doc_id = %s", (doc_id,)
    ).one()
    return row.title if row else ""


def main():
    if len(sys.argv) > 1:
        qtext = " ".join(sys.argv[1:])
    else:
        qtext = sys.stdin.read()
    terms = tokenize(qtext)
    if not terms:
        print("Empty query.", file=sys.stderr)
        return

    cluster = Cluster(SCYLLA_HOSTS, port=SCYLLA_PORT)
    session = cluster.connect()
    try:
        N, dl_avg = fetch_corpus(session)

        term_df = {}
        term_postings = {}
        for t in set(terms):
            v = session.execute(
                f"SELECT df FROM {KEYSPACE}.vocabulary WHERE term = %s", (t,)
            ).one()
            inv = session.execute(
                f"SELECT postings FROM {KEYSPACE}.inverted_index WHERE term = %s", (t,)
            ).one()
            if v is None or inv is None:
                term_df[t] = None
                term_postings[t] = {}
            else:
                term_df[t] = int(v.df)
                term_postings[t] = parse_postings(inv.postings)

        candidate_ids = set()
        for t in set(terms):
            if term_df.get(t) is None:
                continue
            candidate_ids.update(term_postings[t].keys())

        if not candidate_ids:
            print("No matching documents.")
            return

        doc_len_map = {}
        for d in candidate_ids:
            doc_len_map[d] = fetch_doc_len(session, d)

        print(
            "Loaded index from ScyllaDB. Starting Spark — many INFO lines may follow; "
            "wait for the 'Top 10 documents' block at the end.\n",
            flush=True,
        )

        spark = (
            SparkSession.builder.appName("bm25_query")
            .master(os.environ.get("SPARK_MASTER", "yarn"))
            .getOrCreate()
        )
        sc = spark.sparkContext

        terms_bc = sc.broadcast(terms)
        term_df_bc = sc.broadcast(term_df)
        term_postings_bc = sc.broadcast(term_postings)
        doc_len_bc = sc.broadcast(doc_len_map)
        N_bc = sc.broadcast(N)
        dl_avg_bc = sc.broadcast(dl_avg)
        k1_bc = sc.broadcast(K1)
        b_bc = sc.broadcast(B)

        def score_one(doc_id):
            ts = terms_bc.value
            tdf = term_df_bc.value
            tpost = term_postings_bc.value
            dl_map = doc_len_bc.value
            Nloc = N_bc.value
            dl_av = dl_avg_bc.value
            k1 = k1_bc.value
            b = b_bc.value

            dl = dl_map.get(doc_id, 0)
            if dl <= 0 or dl_av <= 0:
                return doc_id, 0.0

            total = 0.0
            for t in ts:
                if tdf.get(t) is None:
                    continue
                tf = tpost.get(t, {}).get(doc_id, 0)
                if tf <= 0:
                    continue
                df = tdf[t]
                idf = math.log(Nloc / float(df))
                denom = k1 * ((1.0 - b) + b * (dl / dl_av)) + tf
                total += idf * (k1 + 1.0) * tf / denom
            return doc_id, total

        rdd = sc.parallelize(list(candidate_ids))
        ranked = rdd.map(score_one).takeOrdered(10, key=lambda x: -x[1])

        print("Top 10 documents (doc_id\ttitle\tBM25):", flush=True)
        for doc_id, scv in ranked:
            title = fetch_title(session, doc_id)
            print(f"{doc_id}\t{title}\t{scv:.6f}", flush=True)

        spark.stop()
    finally:
        cluster.shutdown()


if __name__ == "__main__":
    main()
