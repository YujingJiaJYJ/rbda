"""KuaiRand only, extra analysis: Hadoop Streaming reducer of scripts/08_other_signals.sh.

The mapper's key is the whole event "user \t video \t seconds". Hadoop sorts the keys, so copies of one event arrive
next to each other; the reducer writes each event once (the duplicate rule of the like cleaning job) and counts the
copies it removed.
"""
import sys


def main():
    last, kept, dropped = None, 0, 0
    for line in sys.stdin:
        line = line.rstrip("\n")
        if not line:
            continue
        if line == last:
            dropped += 1
            continue
        sys.stdout.write(line + "\n")
        last = line
        kept += 1
    sys.stderr.write("reporter:counter:rec,signal_events_kept,%d\n" % kept)
    sys.stderr.write("reporter:counter:rec,signal_duplicates_removed,%d\n" % dropped)


if __name__ == "__main__":
    main()
