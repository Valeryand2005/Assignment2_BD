#!/usr/bin/env python3
"""Map DOC lines to partial corpus stats for average document length."""
import sys


def main():
    for line in sys.stdin:
        line = line.strip()
        if line.startswith("DOC\t"):
            parts = line.split("\t")
            if len(parts) >= 4:
                doc_len = int(parts[3])
                print(f"corpus\t1\t{doc_len}")


if __name__ == "__main__":
    main()
