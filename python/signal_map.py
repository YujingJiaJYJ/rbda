"""KuaiRand only, extra analysis: Hadoop Streaming mapper of scripts/08_other_signals.sh.

The proposal counts only likes as positive interactions for KuaiRand (step 2). Likes are rare (1.6% of the views),
so this job builds the same kind of input from a more frequent signal of the raw logs, to test whether ItemCF fails
because the like data are too sparse. SIGNAL (set with -cmdenv) names the 0/1 column that marks a positive:
  long_view   the user watched most of the video (KuaiRand's own flag)
  is_click    the user clicked the video
The rules are those of the like cleaning job (KuaiRandClean, data-ingestion step): a line must have the 19 columns of
the log, numeric non-negative IDs and time, and a 0/1 flag; the header lines are skipped; the time is converted from
milliseconds to Unix seconds. The output key is the event "user \t video \t seconds" (the reducer keeps one copy),
already tab-separated, so it is the input format of the shared experiment code.
"""
import os
import sys

COLUMNS = ["user_id", "video_id", "date", "hourmin", "time_ms", "is_click", "is_like", "is_follow", "is_comment",
           "is_forward", "is_hate", "long_view", "play_time_ms", "duration_ms", "profile_stay_time",
           "comment_stay_time", "is_profile_enter", "is_rand", "tab"]


def main():
    signal = os.environ.get("SIGNAL", "long_view")
    if signal not in COLUMNS[5:12]:
        raise SystemExit("SIGNAL must be one of the 0/1 columns of the log, not %r" % signal)
    col = COLUMNS.index(signal)
    n = {"positive": 0, "not_positive": 0, "header": 0, "bad": 0}
    for line in sys.stdin:
        f = line.rstrip("\r\n").split(",")
        if f[0] == "user_id":
            n["header"] += 1
            continue
        if len(f) != len(COLUMNS) or not (f[0].isdigit() and f[1].isdigit() and f[4].isdigit()) \
                or f[col] not in ("0", "1"):
            if line.strip():
                n["bad"] += 1
            continue
        if f[col] != "1":
            n["not_positive"] += 1
            continue
        n["positive"] += 1
        sys.stdout.write("%s\t%s\t%d\n" % (f[0], f[1], int(f[4]) // 1000))
    for name, value in n.items():
        sys.stderr.write("reporter:counter:rec,signal_%s,%d\n" % (name, value))


if __name__ == "__main__":
    main()
