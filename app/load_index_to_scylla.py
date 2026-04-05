"""Load MapReduce text output from stdin into ScyllaDB tables."""
import os
import sys
import time

from cassandra.cluster import Cluster

KEYSPACE = "search_engine"
SCYLLA_HOSTS = os.environ.get("SCYLLA_HOST", "scylla-server").split(",")
SCYLLA_PORT = int(os.environ.get("SCYLLA_PORT", "9042"))


def connect_with_retries(max_wait_s=120):
    deadline = time.time() + max_wait_s
    last = None
    while time.time() < deadline:
        try:
            cluster = Cluster(SCYLLA_HOSTS, port=SCYLLA_PORT, connect_timeout=10)
            return cluster, cluster.connect()
        except Exception as e:
            last = e
            time.sleep(2)
    raise last


def ensure_schema(session):
    session.execute(
        f"""
        CREATE KEYSPACE IF NOT EXISTS {KEYSPACE}
        WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': 1}};
        """
    )
    session.set_keyspace(KEYSPACE)
    session.execute(
        """
        CREATE TABLE IF NOT EXISTS corpus_stats (
            id text PRIMARY KEY,
            n int,
            dl_avg double
        );
        """
    )
    session.execute(
        """
        CREATE TABLE IF NOT EXISTS documents (
            doc_id text PRIMARY KEY,
            title text,
            doc_len int
        );
        """
    )
    session.execute(
        """
        CREATE TABLE IF NOT EXISTS vocabulary (
            term text PRIMARY KEY,
            df int
        );
        """
    )
    session.execute(
        """
        CREATE TABLE IF NOT EXISTS inverted_index (
            term text PRIMARY KEY,
            postings text
        );
        """
    )
    for t in ("corpus_stats", "documents", "vocabulary", "inverted_index"):
        session.execute(f"TRUNCATE {t};")


def load_from_stdin(session):
    ins_doc = session.prepare(
        f"INSERT INTO {KEYSPACE}.documents (doc_id, title, doc_len) VALUES (?, ?, ?)"
    )
    ins_v = session.prepare(
        f"INSERT INTO {KEYSPACE}.vocabulary (term, df) VALUES (?, ?)"
    )
    ins_i = session.prepare(
        f"INSERT INTO {KEYSPACE}.inverted_index (term, postings) VALUES (?, ?)"
    )
    ins_c = session.prepare(
        f"INSERT INTO {KEYSPACE}.corpus_stats (id, n, dl_avg) VALUES (?, ?, ?)"
    )

    n_doc_lines = 0
    corpus_line = None

    for raw in sys.stdin:
        line = raw.rstrip("\n")
        if not line:
            continue
        parts = line.split("\t")
        head = parts[0]
        if head == "DOC" and len(parts) >= 4:
            doc_id, title, doc_len = parts[1], parts[2], int(parts[3])
            session.execute(ins_doc, (doc_id, title, doc_len))
            n_doc_lines += 1
        elif head == "VOCAB" and len(parts) >= 3:
            term, df = parts[1], int(parts[2])
            session.execute(ins_v, (term, df))
        elif head == "INDEX" and len(parts) >= 3:
            term, postings = parts[1], parts[2]
            session.execute(ins_i, (term, postings))
        elif head == "CORPUS" and len(parts) >= 3:
            corpus_line = (int(parts[1]), float(parts[2]))

    if corpus_line:
        n, dl_avg = corpus_line
        session.execute(ins_c, ("global", n, dl_avg))
    return n_doc_lines


def main():
    cluster, session = connect_with_retries()
    try:
        ensure_schema(session)
        n = load_from_stdin(session)
        print(f"Loaded documents rows: {n}", file=sys.stderr)
    finally:
        cluster.shutdown()


if __name__ == "__main__":
    main()
