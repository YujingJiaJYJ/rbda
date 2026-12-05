"""Step 6, Hadoop Streaming job R6a (mapper): requests for neighbour lists, keyed by item.

Input, two kinds of lines:
  U \t user \t n_train \t eligible \t ... (the Trino selection, step 5): for an eligible user, one request per
      history item (position 0..9) and per tip item (positions T0, T1, ...)
  S \t item \t neighbour list               (ItemCF similarities from MapReduce job R4)
Output:  item \t U \t user \t position     and     item \t S \t neighbour list
"""
import os
import sys

sys.path.insert(0, os.getcwd())     # Hadoop links each shipped file into the task folder; reclib.py is found there
from reclib import lst  # noqa: E402


def main():
    out = sys.stdout
    for line in sys.stdin:
        f = line.rstrip("\n").split("\t")
        if f[0] == "U" and len(f) >= 12:
            if f[3] != "1":
                continue
            user = f[1]
            for p, item in enumerate(lst(f[7])):
                out.write("%s\tU\t%s\t%d\n" % (item, user, p))
            for j, tip in enumerate(lst(f[11])):
                out.write("%s\tU\t%s\tT%d\n" % (tip[:tip.rfind(":")], user, j))
        elif f[0] == "S" and len(f) >= 3:
            out.write("%s\tS\t%s\n" % (f[1], f[2]))


if __name__ == "__main__":
    main()
