#!/usr/bin/env python3
"""Aggregate corpus size N and average document length."""
import sys


def main():
    n = 0
    sum_dl = 0
    for line in sys.stdin:
        parts = line.strip().split("\t")
        if len(parts) >= 3 and parts[0] == "corpus":
            n += int(parts[1])
            sum_dl += int(parts[2])
    if n > 0:
        print(f"CORPUS\t{n}\t{sum_dl / n}")


if __name__ == "__main__":
    main()
