"""
Prepare corpus: 100 docs from parquet -> local data/*.txt -> HDFS /data -> RDD TSV -> /input/data (1 partition).
No Pandas; PySpark only.

Usage:
  spark-submit --master 'local[*]' prepare_data.py parquet
  hdfs dfs -put data/*.txt /data/
  spark-submit --master yarn prepare_data.py tsv
"""
import os
import re
import sys
import unicodedata

from pathvalidate import sanitize_filename
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

NUM_DOCS = 100
PARQUET_PATH = os.environ.get("PARQUET_PATH", "file:///app/a.parquet")
HDFS_DOCS_GLOB = os.environ.get("HDFS_DOCS_GLOB", "/data/*.txt")
OUTPUT_RDD_PATH = os.environ.get("OUTPUT_RDD_PATH", "/input/data")


def parquet_read_path(raw: str) -> str:
    """Spark uses the cluster default FS for absolute paths unless scheme is given; local files need file://."""
    p = (raw or "").strip()
    if not p:
        return "file:///app/a.parquet"
    if p.startswith(("file:", "hdfs:", "s3a:", "wasb:", "gs:")):
        return p
    if p.startswith("/"):
        return "file://" + p
    return p


def ascii_slug(title: str, max_len: int = 120) -> str:
    """ASCII-only slug for safe Linux/HDFS/bash globs (no mojibake in filenames)."""
    t = unicodedata.normalize("NFKD", (title or "").strip())
    t = t.encode("ascii", "ignore").decode("ascii")
    t = re.sub(r"[^A-Za-z0-9]+", "_", t).strip("_")
    return (t or "untitled")[:max_len]


def tokenize_filename(basename: str):
    """Parse '<id>_<title>.txt' -> (id_str, title_with_underscores)."""
    name = basename
    if name.lower().endswith(".txt"):
        name = name[:-4]
    idx = name.find("_")
    if idx <= 0:
        return None, None
    return name[:idx], name[idx + 1 :]


def write_documents_local(spark: SparkSession):
    df = spark.read.parquet(parquet_read_path(PARQUET_PATH))
    df = df.select("id", "title", "text")
    df = df.filter(F.col("text").isNotNull() & (F.length(F.trim(F.col("text"))) > 0))

    total = df.count()
    if total == 0:
        raise RuntimeError("No non-empty rows in parquet.")

    sample_frac = min(1.0, (NUM_DOCS * 2.0) / float(total))
    df = df.sample(withReplacement=False, fraction=sample_frac, seed=42).limit(NUM_DOCS)

    os.makedirs("data", exist_ok=True)
    for row in df.collect():
        text = row["text"] or ""
        if not str(text).strip():
            continue
        doc_id = str(row["id"])
        slug = ascii_slug(str(row["title"]))
        base = sanitize_filename(f"{doc_id}_{slug}".replace(" ", "_"))
        base = re.sub(r"[^A-Za-z0-9._-]", "_", base)
        path = os.path.join("data", base + ".txt")
        with open(path, "w", encoding="utf-8") as f:
            f.write(str(text))


def run_parquet_stage():
    spark = (
        SparkSession.builder.appName("prepare_parquet")
        .master("local[*]")
        .config("spark.sql.parquet.enableVectorizedReader", "true")
        .getOrCreate()
    )
    try:
        write_documents_local(spark)
    finally:
        spark.stop()


def run_tsv_stage():
    spark = (
        SparkSession.builder.appName("prepare_tsv")
        .master(os.environ.get("SPARK_MASTER", "yarn"))
        .getOrCreate()
    )
    sc = spark.sparkContext

    def split_path_content(pair):
        path, content = pair
        base = os.path.basename(path)
        doc_id, title = tokenize_filename(base)
        if doc_id is None:
            return None
        text = content or ""
        if isinstance(text, bytes):
            text = text.decode("utf-8", errors="replace")
        title = title.replace("\t", " ").replace("\n", " ")
        text = text.replace("\t", " ").replace("\n", " ")
        return "\t".join([doc_id, title, text])

    try:
        rdd = sc.wholeTextFiles(HDFS_DOCS_GLOB)
        out = rdd.map(split_path_content).filter(lambda x: x is not None).coalesce(1)
        out.saveAsTextFile(OUTPUT_RDD_PATH)
    finally:
        spark.stop()


def main():
    if len(sys.argv) < 2:
        print("Usage: prepare_data.py parquet|tsv", file=sys.stderr)
        sys.exit(1)
    mode = sys.argv[1].lower().strip()
    if mode == "parquet":
        run_parquet_stage()
    elif mode == "tsv":
        run_tsv_stage()
    else:
        print("Unknown mode:", mode, file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
