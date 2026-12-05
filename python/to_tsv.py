"""KuaiRand only, Hadoop Streaming mapper of scripts/04_prepare_input.sh (map-only job, no reducer).

The KuaiRand cleaning job wrote one like per line as  user_id,video_id,unix_seconds  (comma-separated).
The team's shared experiment code (steps 3-7) reads tab-separated lines:  user_id <TAB> item_id <TAB> timestamp.
This mapper only changes the separator. It does not filter or change any value; a line that does not have exactly
three fields is counted (counter rec,bad_lines) and left out, so the job's counters show whether anything was lost.

Hadoop Streaming gives the mapper its input lines on stdin and takes the output lines from stdout. A line written
to stderr in the form  reporter:counter:<group>,<name>,<amount>  increases a Hadoop counter.
"""
import sys


def main():
    good = 0
    bad = 0
    for line in sys.stdin:
        fields = line.strip().split(",")
        if len(fields) != 3:
            if line.strip():
                bad += 1
            continue
        sys.stdout.write(fields[0] + "\t" + fields[1] + "\t" + fields[2] + "\n")
        good += 1
    sys.stderr.write("reporter:counter:rec,prepared_lines,%d\n" % good)
    sys.stderr.write("reporter:counter:rec,bad_lines_prepare,%d\n" % bad)


if __name__ == "__main__":
    main()
