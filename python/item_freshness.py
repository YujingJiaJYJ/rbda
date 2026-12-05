"""KuaiRand only, extra analysis: how fast do liked videos go out of fashion? (explains the recent-window results)

    hdfs dfs -cat $BASE/clean/part-* | python3 item_freshness.py <cutoff t* in Unix seconds> > results/item_freshness.csv

Reads the prepared likes ("user \t video \t seconds") and writes one CSV with these statistics (column "statistic"):
  span_*            for videos liked at least twice in training: days between their first and last like
  target_age_*      for the test likes of videos in the training catalog that the user had not liked before (the
                    target rule of step 5, here over all users, not only those with 10+ training likes): days between
                    the video's first like and t*. A small age means a new video.
  test_new_video_share   share of the distinct test (user, video) pairs whose video has no training like at all
  same_day_new_share     per day of the log, share of the likes going to videos first liked on that same day (mean)
All values come from the same cleaned likes as the main experiment; nothing is sampled.
"""
import sys
from collections import defaultdict

DAY = 86400


def quantiles(xs, qs):
    xs = sorted(xs)
    return [xs[min(len(xs) - 1, int(q * len(xs)))] for q in qs] if xs else [""] * len(qs)


def main():
    cutoff = int(sys.argv[1])
    first, last, train_pairs, test_pairs = {}, {}, set(), set()
    day_likes = defaultdict(list)
    for line in sys.stdin:
        f = line.rstrip("\n").split("\t")
        if len(f) != 3:
            continue
        u, i, t = f[0], f[1], int(f[2])
        day_likes[t // DAY].append((i, t))
        if t < cutoff:
            train_pairs.add((u, i))
            first[i] = min(first.get(i, t), t)
            last[i] = max(last.get(i, t), t)
        else:
            test_pairs.add((u, i))
    out = [("training_videos", len(first))]
    liked_twice = [(last[i] - first[i]) / DAY for i in first if (last[i] > first[i])]
    multi = sum(1 for i in first if last[i] > first[i])
    out.append(("training_videos_liked_at_two_times", multi))
    for q, v in zip(("median", "p75", "p90"), quantiles(liked_twice, (0.5, 0.75, 0.9))):
        out.append(("span_days_%s" % q, "%.2f" % v))
    new = [(u, i) for u, i in test_pairs if (u, i) not in train_pairs]
    ooc = sum(1 for _, i in new if i not in first)
    out.append(("test_new_pairs", len(new)))   # all users (the experiment keeps users with 10+ training likes)
    out.append(("test_new_video_share", "%.4f" % (ooc / float(len(new)))))
    ages = [(cutoff - first[i]) / DAY for _, i in new if i in first]
    out.append(("in_catalog_test_pairs", len(ages)))
    for d in (1, 3, 7, 14):
        out.append(("target_age_share_le_%dd" % d, "%.4f" % (sum(1 for a in ages if a <= d) / float(len(ages)))))
    for q, v in zip(("median", "p75", "p90"), quantiles(ages, (0.5, 0.75, 0.9))):
        out.append(("target_age_days_%s" % q, "%.2f" % v))
    # per day: share of that day's likes whose video was first liked the same day (over the whole log)
    first_all = {}
    for d in sorted(day_likes):
        for i, t in day_likes[d]:
            first_all[i] = min(first_all.get(i, t), t)
    shares = []
    for d in sorted(day_likes)[1:]:                 # the first day has no history
        likes = day_likes[d]
        shares.append(sum(1 for i, _ in likes if first_all[i] // DAY == d) / float(len(likes)))
    out.append(("same_day_new_share_mean", "%.4f" % (sum(shares) / len(shares))))
    sys.stdout.write("statistic,value\n")
    for k, v in out:
        sys.stdout.write("%s,%s\n" % (k, v))


if __name__ == "__main__":
    main()
