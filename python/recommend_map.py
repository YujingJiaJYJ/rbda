"""Step 6, Hadoop Streaming job R6b (mapper): brings together, per user, the selection row and the neighbour lists.

Input:  U lines (Trino selection, step 5) and Q lines (output of job R6a).
Output: user \t U \t n_train \t history \t history times \t targets \t training items \t tips \t excluded targets
        user \t Q \t position \t neighbour list
"""
import sys


def main():
    out = sys.stdout
    for line in sys.stdin:
        f = line.rstrip("\n").split("\t")
        if f[0] == "U" and len(f) >= 12:
            if f[3] == "1":
                out.write("\t".join([f[1], "U", f[2], f[7], f[8], f[9], f[10], f[11], f[6]]) + "\n")
        elif f[0] == "Q" and len(f) >= 5:
            out.write("%s\tQ\t%s\t%s\n" % (f[1], f[2], f[4]))


if __name__ == "__main__":
    main()
