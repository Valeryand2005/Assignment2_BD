#!/usr/bin/env python3
"""Aggregate postings per term; emit DOC / VOCAB / INDEX lines."""
import sys


def flush(current_key, buffer):
    if current_key is None:
        return
    if current_key.startswith("d:"):
        doc_id = current_key[2:]
        for val in buffer:
            title, doc_len_s = val.rsplit("\t", 1)
            print(f"DOC\t{doc_id}\t{title}\t{doc_len_s}")
    else:
        term = current_key[2:]
        postings = []
        for val in buffer:
            doc_id, tf_s = val.split("\t", 1)
            postings.append((doc_id, int(tf_s)))
        df = len(postings)
        posting_str = "|".join(f"{d}:{tf}" for d, tf in postings)
        print(f"VOCAB\t{term}\t{df}")
        print(f"INDEX\t{term}\t{posting_str}")


def main():
    current_key = None
    buffer = []
    for line in sys.stdin:
        line = line.rstrip("\n")
        if not line:
            continue
        try:
            key, val = line.split("\t", 1)
        except ValueError:
            continue
        if key != current_key:
            flush(current_key, buffer)
            current_key = key
            buffer = []
        buffer.append(val)
    flush(current_key, buffer)


if __name__ == "__main__":
    main()
