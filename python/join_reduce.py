"""Step 6, Hadoop Streaming job R6a (reducer): sends each item's neighbour list to the users who asked for it.

One group per item: the item's neighbour list (S) and the requests (U user position). Output, keyed by user for the
next job:  Q \t user \t position \t item \t neighbour list
No task holds the whole similarity table in memory. An item without neighbours contributes nothing.
"""
import os
import sys

sys.path.insert(0, os.getcwd())     # Hadoop links each shipped file into the task folder; reclib.py is found there
from reclib import Counters, keyed_groups  # noqa: E402


def main():
    out, cnt = sys.stdout, Counters()
    for item, values in keyed_groups(sys.stdin):
        neighbours, requests = None, []
        for v in values:
            if v[0] == "S":
                neighbours = v[1] if len(v) > 1 else ""
            elif v[0] == "U":
                requests.append((v[1], v[2]))
        if not requests:
            continue
        if not neighbours:
            cnt.add("history_items_without_neighbors", len(requests))
            continue
        for user, pos in requests:
            out.write("Q\t%s\t%s\t%s\t%s\n" % (user, pos, item, neighbours))
        cnt.add("history_items_joined", len(requests))
    cnt.report()


if __name__ == "__main__":
    main()
