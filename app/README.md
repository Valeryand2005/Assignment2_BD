## app folder

This folder contains the `data` folder and all scripts and source code for the search engine.

### data
Stores plain-text documents (`<doc_id>_<doc_title>.txt`) before/after HDFS upload. The sample run uses **100** articles from `a.parquet`.

### mapreduce
`mapperx.py` / `reducerx.py` for Hadoop Streaming pipelines (see `create_index.sh`).

### app.py
Optional helpers; main loading logic is in `store_index.sh` (embedded Python) or you can extend this file.

### app.sh
Docker entrypoint: SSH, `start-services.sh`, venv, `pip install`, optional `prepare_data.sh`, `index.sh`, demo `search.sh`.

### create_index.sh
Runs MapReduce jobs; writes `/indexer/pipeline1` and `/indexer/pipeline2` on HDFS.

### index.sh
Runs `create_index.sh` then `store_index.sh`.

### prepare_data.py
PySpark: sample **100** documents from parquet, write UTF-8 text files under `data/`, then read `/data` from HDFS and write a single-partition TSV under `/input/data`.

### prepare_data.sh
Puts `a.parquet` on HDFS and runs `prepare_data.py`.

### query.py
PySpark RDD job: reads query from stdin, loads index from **ScyllaDB**, ranks by **BM25**, prints top 10 `doc_id` and `title`.

### requirements.txt
Python dependencies (installed in `app.sh`).

### search.sh
Submits `query.py` to YARN with a query string argument.

### start-services.sh
Starts HDFS, YARN, MapReduce history server; copies Spark jars to HDFS.

### store_index.sh
Creates schema in ScyllaDB and loads index data from HDFS.

### add_to_index.sh (optional)
Indexes one local plain-text file and updates ScyllaDB (see script header).
