"""
Add a single local UTF-8 document to ScyllaDB index (optional incremental indexing).
Filename must be <doc_id>_<title>.txt (title may use underscores for spaces).
Uses same tokenization as MapReduce mapper1.
"""
import os
import re
import sys
from collections import Counter

from cassandra.cluster import Cluster

WORD_RE = re.compile(r"[A-Za-z0-9]+", re.UNICODE)

KEYSPACE = "search_engine"
SCYLLA_HOSTS = os.environ.get("SCYLLA_HOST", "scylla-server").split(",")
SCYLLA_PORT = int(os.environ.get("SCYLLA_PORT", "9042"))


def tokenize(text: str):
    return [m.group(0).lower() for m in WORD_RE.finditer(text or "")]


def parse_postings(postings: str):
    out = {}
    if not postings:
        return out
    for chunk in postings.split("|"):
        if not chunk or ":" not in chunk:
            continue
        d, tf_s = chunk.split(":", 1)
        out[d] = int(tf_s)
    return out


def serialize_postings(m: dict):
    return "|".join(f"{d}:{tf}" for d, tf in sorted(m.items()))


def main():
    if len(sys.argv) < 2:
        print("Usage: incremental_add.py <path_to_doc.txt>", file=sys.stderr)
        sys.exit(1)
    path = sys.argv[1]
    base = os.path.basename(path)
    if not base.lower().endswith(".txt"):
        print("Expected .txt file.", file=sys.stderr)
        sys.exit(1)
    name = base[:-4]
    idx = name.find("_")
    if idx <= 0:
        print("Filename must be <doc_id>_<title>.txt", file=sys.stderr)
        sys.exit(1)
    doc_id, title = name[:idx], name[idx + 1 :]

    with open(path, encoding="utf-8", errors="replace") as f:
        text = f.read()
    toks = tokenize(text)
    doc_len = len(toks)
    if doc_len == 0:
        print("Empty document.", file=sys.stderr)
        sys.exit(1)
    counts = Counter(toks)

    cluster = Cluster(SCYLLA_HOSTS, port=SCYLLA_PORT)
    session = cluster.connect()
    session.set_keyspace(KEYSPACE)

    row = session.execute(
        "SELECT n, dl_avg FROM corpus_stats WHERE id = %s", ("global",)
    ).one()
    if row is None:
        print("Run full index.sh first.", file=sys.stderr)
        sys.exit(1)
    old_n, old_avg = int(row.n), float(row.dl_avg)
    new_n = old_n + 1
    new_avg = (old_avg * old_n + doc_len) / float(new_n)

    existing = session.execute(
        "SELECT doc_id FROM documents WHERE doc_id = %s", (doc_id,)
    ).one()
    if existing:
        print("doc_id already indexed:", doc_id, file=sys.stderr)
        sys.exit(1)

    for term, tf in counts.items():
        v = session.execute(
            "SELECT df FROM vocabulary WHERE term = %s", (term,)
        ).one()
        inv = session.execute(
            "SELECT postings FROM inverted_index WHERE term = %s", (term,)
        ).one()
        if v is None:
            new_df = 1
            m = {doc_id: tf}
        else:
            m = parse_postings(inv.postings if inv else "")
            if doc_id in m:
                print("Inconsistent state: term already has doc", term, file=sys.stderr)
                sys.exit(1)
            m[doc_id] = tf
            new_df = int(v.df) + 1
        session.execute(
            "INSERT INTO vocabulary (term, df) VALUES (%s, %s)", (term, new_df)
        )
        session.execute(
            "INSERT INTO inverted_index (term, postings) VALUES (%s, %s)",
            (term, serialize_postings(m)),
        )

    session.execute(
        "INSERT INTO documents (doc_id, title, doc_len) VALUES (%s, %s, %s)",
        (doc_id, title, doc_len),
    )
    session.execute(
        "INSERT INTO corpus_stats (id, n, dl_avg) VALUES (%s, %s, %s)",
        ("global", new_n, new_avg),
    )

    cluster.shutdown()
    print("Added document", doc_id, title)


if __name__ == "__main__":
    main()
