# big-data-assignment2 — Simple Search Engine (MapReduce + ScyllaDB + Spark)

## Prerequisites
- Docker
- Docker Compose

## How to run
```bash
docker compose up
```

This starts:
- Hadoop master (`cluster-master`) and one worker (`cluster-slave-1`)
- **ScyllaDB** (CQL-compatible; replaces Cassandra from the course template)

The master container runs `app/app.sh`, which starts HDFS/YARN, prepares **100** Wikipedia documents from `a.parquet`, builds the index with MapReduce, loads ScyllaDB, and runs a sample search.

Place `a.parquet` (Kaggle Wikipedia dump) in `app/` before building, or copy it into the container at `/app/a.parquet` (see `app/prepare_data.sh`).

## Repository layout
See `app/README.md` for script descriptions.
