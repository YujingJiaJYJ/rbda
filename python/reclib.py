"""Shared helpers for the Python steps of the experiment (Hadoop Streaming jobs and the evaluation).

Kept compatible with Python 3.6, which some cluster nodes still run.
"""
import itertools
import math
import sys

GROUP = "rec"                                   # counter group, the same as the MapReduce jobs


def lst(s):
    """'a,b,c' -> ['a', 'b', 'c']; '' -> []."""
    return s.split(",") if s else []


def gain(rank):
    """DCG gain of a hit at this rank (rank starts at 1)."""
    return 1.0 / (math.log(rank + 1) / math.log(2))


def idcg(n_targets, k):
    """Ideal DCG of a list with min(n_targets, k) hits at the top."""
    return sum(gain(r) for r in range(1, min(n_targets, k) + 1))


def keyed_groups(stream):
    """Groups the sorted 'key \\t value' lines of a streaming reducer: yields (key, [value fields])."""
    rows = (line.rstrip("\n").split("\t") for line in stream)
    for key, grp in itertools.groupby(rows, key=lambda f: f[0]):
        yield key, [f[1:] for f in grp]


class Counters(object):
    """Hadoop Streaming counters: collected in memory, reported once at the end of the task."""

    def __init__(self):
        self.c = {}

    def add(self, name, n=1):
        self.c[name] = self.c.get(name, 0) + n

    def report(self):
        for name in sorted(self.c):
            sys.stderr.write("reporter:counter:%s,%s,%d\n" % (GROUP, name, self.c[name]))
        sys.stderr.flush()
