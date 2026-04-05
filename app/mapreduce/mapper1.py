#!/usr/bin/env python3
"""Emit document metadata and per-term posting lines for Hadoop Streaming."""
import re
import sys
from collections import Counter

WORD_RE = re.compile(r"[A-Za-z0-9]+", re.UNICODE)


def tokenize(text: str):
    return [m.group(0).lower() for m in WORD_RE.finditer(text or "")]


def main():
    for line in sys.stdin:
        line = line.rstrip("\n")
        if not line:
            continue
        parts = line.split("\t", 2)
        if len(parts) < 3:
            continue
        doc_id, title, text = parts[0], parts[1], parts[2]
        title = title.replace("\t", " ")
        toks = tokenize(text)
        doc_len = len(toks)
        if doc_len == 0:
            continue
        counts = Counter(toks)
        print(f"d:{doc_id}\t{title}\t{doc_len}")
        for term, tf in counts.items():
            print(f"t:{term}\t{doc_id}\t{tf}")


if __name__ == "__main__":
    main()
