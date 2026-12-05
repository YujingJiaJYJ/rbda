"""Step 7 (Python): evaluate and compare (proposal, step 7). Writes the result CSV files of one dataset.

    python3 evaluate.py --dataset yelp --out results/rec_yelp --metrics metrics.tsv --users users.tsv \
        --cutoff cutoff.tsv --popularity popularity.tsv [--counters counters.tsv] [--business business.tsv] \
        [--recent-days 30] [--k 20] [--boot 1000] [--seed 42]

Inputs (copied from HDFS by scripts/06_collect_rec.sh): the per-user results of step 6 (M lines), the Trino selection
of step 5 (U lines), the cutoff and popularity outputs of the MapReduce jobs, and the job counters.
Outputs (every file has a dataset column, so the four datasets stack in Tableau):
  metrics.csv        per h and method: users, mean Recall@20 and NDCG@20, hit rate, fallback shares, coverage
                     (distinct items recommended and their share of the catalog), mean popularity of the recommendations
  improvement.csv    ItemCF minus each baseline (and tips_gain = ItemCF + tips minus ItemCF; itemcf_group_gain =
                     ItemCF in the user's group minus ItemCF; itemcf_group_vs_pop_group = ItemCF in the user's group
                     minus same-group popularity): mean difference, 95%
                     paired bootstrap interval (users resampled with replacement; the same resample for both methods),
                     share of users for whom ItemCF is better
  switchover.csv     per baseline and metric: the smallest h whose interval lies entirely above 0 ("none" if never)
  segments.csv       results by user activity (distinct training items: 10-19, 20-49, 50-99, 100+)
  dataset_stats.csv  cutoff, sizes, eligible users, excluded targets (repeat visits, outside the training catalog), ...
  top_items.csv      the 20 most popular items (all-time and recent); for Yelp with name, city, state
"""
import argparse
import csv
import math
import os
import random
import sys

METHODS = ["itemcf", "pop_all", "pop_recent", "pop_group", "itemcf_group", "itemcf_tips", "pop_checkin"]
METRICS = ["recall", "ndcg"]
SEGMENTS = ["<10", "10-19", "20-49", "50-99", "100+"]


def segment(n):
    return "<10" if n < 10 else "10-19" if n < 20 else "20-49" if n < 50 else "50-99" if n < 100 else "100+"


def f6(x):
    return "%.6f" % x


def read_tsv(path):
    if not path or not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as fh:
        return [line.rstrip("\n").split("\t") for line in fh if line.strip()]


def write_csv(path, header, rows):
    with open(path, "w", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh, lineterminator="\n")
        w.writerow(header)
        w.writerows(rows)


def load_metrics(path):
    """h -> {user: {method: (recall, ndcg, hit, fallback slots, mean popularity)}}, n_train per user, coverage."""
    data, n_train, cover = {}, {}, {}
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            f = line.rstrip("\n").split("\t")
            if f[0] != "M" or len(f) < 12 or f[3] not in METHODS:
                continue
            user, h, m = f[1], int(f[2]), f[3]
            data.setdefault(h, {}).setdefault(user, {})[m] = (
                float(f[4]), float(f[5]), 1 if int(f[6]) > 0 else 0, int(f[8]), float(f[11]))
            n_train[user] = int(f[10])
            if len(f) > 12 and f[12]:
                cover.setdefault((h, m), set()).update(f[12].split(","))
    return data, n_train, cover


def summarize(data, n_train, cover, k, boot, seed, train_items):
    metric_rows, imp_rows, seg_rows = [], [], []
    for h in sorted(data):
        users = data[h]
        rows = sorted(u for u in users if "itemcf" in users[u])
        n = len(rows)
        if n == 0:
            continue
        present = []
        for m in METHODS:
            have = sum(1 for u in rows if m in users[u])
            if have == n:
                present.append(m)
            elif have:
                sys.stderr.write("warning: method %s has results for only %d of %d users at h=%d; left out\n"
                                 % (m, have, n, h))
        for m in present:
            vals = [users[u][m] for u in rows]
            s = [sum(v[i] for v in vals) for i in range(5)]
            fb_users = sum(1 for v in vals if v[3] > 0)
            cov = len(cover.get((h, m), ()))
            metric_rows.append([h, m, n, f6(s[0] / n), f6(s[1] / n), f6(s[2] / n), f6(s[3] / float(n * k)),
                                f6(fb_users / float(n)), cov, f6(cov / float(train_items)) if train_items else "",
                                "%.4f" % (s[4] / n)])
            seg = {}
            for u, v in zip(rows, vals):
                a = seg.setdefault(segment(n_train[u]), [0, 0.0, 0.0])
                a[0] += 1
                a[1] += v[0]
                a[2] += v[1]
            for sg in SEGMENTS:
                if sg in seg:
                    a = seg[sg]
                    seg_rows.append([h, m, sg, a[0], f6(a[1] / a[0]), f6(a[2] / a[0])])
        pairs = []                                     # (label, method a, method b, metric index): a - b
        for m in present:
            if m == "itemcf":
                continue
            for x in range(2):
                if m == "itemcf_tips":                 # gain from tips: ItemCF + tips minus ItemCF
                    pairs.append(("tips_gain", "itemcf_tips", "itemcf", x))
                elif m == "itemcf_group":              # gain from location: ItemCF in the user's group minus ItemCF
                    pairs.append(("itemcf_group_gain", "itemcf_group", "itemcf", x))
                else:
                    pairs.append((m, "itemcf", m, x))
        if "itemcf_group" in present and "pop_group" in present:   # local personalization vs. local popularity
            for x in range(2):
                pairs.append(("itemcf_group_vs_pop_group", "itemcf_group", "pop_group", x))
        diffs = [[users[u][a][x] - users[u][b][x] for u in rows] for _, a, b, x in pairs]
        boots = [[] for _ in pairs]
        rnd = random.Random(seed * 1000 + h)
        population = range(n)
        for _ in range(boot):
            idx = rnd.choices(population, k=n)
            for p, d in enumerate(diffs):
                boots[p].append(sum(map(d.__getitem__, idx)) / n)
        for p, (label, _, _, x) in enumerate(pairs):
            d = diffs[p]
            b = sorted(boots[p])
            lo = b[int(math.floor(0.025 * boot))] if boot else float("nan")
            hi = b[max(0, int(math.ceil(0.975 * boot)) - 1)] if boot else float("nan")
            imp_rows.append([h, label, METRICS[x], f6(sum(d) / n), f6(lo), f6(hi),
                             f6(sum(1 for v in d if v > 0) / float(n))])
    return metric_rows, imp_rows, seg_rows


def switchover(imp_rows):
    sw = {}
    for h, base, metric, mean, lo, _, _ in sorted(imp_rows, key=lambda r: (r[1], r[2], r[0])):
        key = (base, metric)
        s = sw.setdefault(key, ["none", "none"])
        if s[0] == "none" and float(lo) > 0:
            s[0] = str(h)
        if s[1] == "none" and float(mean) > 0:
            s[1] = str(h)
    return [[b, m, v[0], v[1]] for (b, m), v in sorted(sw.items())]


def selection_stats(users_path):
    """Counts from the Trino selection (one U row per user with enough training items)."""
    s = dict.fromkeys(["users_min_train", "users_eligible", "eligible_targets", "test_targets", "targets_not_in_catalog",
                       "repeat_test_items", "users_only_repeat_tests", "users_no_catalog_target",
                       "eligible_users_ooc_targets_excluded", "eligible_users_with_tips"], 0)
    for f in read_tsv(users_path):
        if f[0] != "U" or len(f) < 12:
            continue
        n_t, n_r, n_o = int(f[4]), int(f[5]), int(f[6])
        s["users_min_train"] += 1
        s["test_targets"] += n_t + n_o                # new test items (not seen in training), before the catalog rule
        s["targets_not_in_catalog"] += n_o
        s["repeat_test_items"] += n_r
        if f[3] == "1":
            s["users_eligible"] += 1
            s["eligible_targets"] += n_t
            s["eligible_users_ooc_targets_excluded"] += n_o
            if f[11]:
                s["eligible_users_with_tips"] += 1
        elif n_o > 0:
            s["users_no_catalog_target"] += 1
        elif n_r > 0:
            s["users_only_repeat_tests"] += 1
    s["out_of_catalog_share"] = f6(s["targets_not_in_catalog"] / float(s["test_targets"])) if s["test_targets"] else "0"
    return s


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--metrics", required=True)
    ap.add_argument("--users", required=True)
    ap.add_argument("--cutoff", required=True)
    ap.add_argument("--popularity", required=True)
    ap.add_argument("--counters")
    ap.add_argument("--business")
    ap.add_argument("--recent-days", type=int, default=30)
    ap.add_argument("--k", type=int, default=20)
    ap.add_argument("--boot", type=int, default=1000)
    ap.add_argument("--seed", type=int, default=42)
    a = ap.parse_args()
    d = a.dataset
    os.makedirs(a.out, exist_ok=True)

    pop = read_tsv(a.popularity)
    gstats = [(f[1], f[2]) for f in pop if f[0] == "G" and len(f) >= 3]
    train_items = int(dict(gstats).get("train_items", "0"))
    data, n_train, cover = load_metrics(a.metrics)
    if not data:
        raise SystemExit("no per-user results (M lines) in %s" % a.metrics)
    metric_rows, imp_rows, seg_rows = summarize(data, n_train, cover, a.k, a.boot, a.seed, train_items)

    write_csv(os.path.join(a.out, "metrics.csv"),
              ["dataset", "h", "method", "users", "recall_at_20", "ndcg_at_20", "hit_rate", "fallback_slot_share",
               "fallback_user_share", "items_recommended", "coverage_share", "avg_popularity_of_recs"],
              [[d] + r for r in metric_rows])
    write_csv(os.path.join(a.out, "improvement.csv"),
              ["dataset", "h", "baseline", "metric", "mean_difference", "ci_low", "ci_high",
               "share_users_itemcf_better"], [[d] + r for r in imp_rows])
    write_csv(os.path.join(a.out, "switchover.csv"),
              ["dataset", "baseline", "metric", "switchover_h", "first_h_itemcf_mean_higher"],
              [[d] + r for r in switchover(imp_rows)])
    write_csv(os.path.join(a.out, "segments.csv"),
              ["dataset", "h", "method", "activity_segment", "users", "recall_at_20", "ndcg_at_20"],
              [[d] + r for r in seg_rows])

    stats, seen = [], set()

    def stat(name, value):
        if name not in seen:
            seen.add(name)
            stats.append([d, name, value])
    for f in read_tsv(a.cutoff):
        if len(f) >= 2:
            stat(f[0], f[1])
    stat("recent_window_days", a.recent_days)
    for name, value in gstats:
        stat(name, value)
    for name, value in selection_stats(a.users).items():
        stat(name, value)
    for f in read_tsv(a.counters):
        if len(f) >= 2:
            stat(f[0], f[1])
    write_csv(os.path.join(a.out, "dataset_stats.csv"), ["dataset", "statistic", "value"], stats)

    names = {}
    for f in read_tsv(a.business):
        if len(f) >= 4:
            names[f[0]] = (f[1], f[2], f[3])
    top_rows = []
    for tag, label in (("A", "all_time"), ("R", "recent_%dd" % a.recent_days)):
        for f in pop:
            if f[0] == tag and len(f) >= 4 and int(f[1]) <= 20:
                nm, city, state = names.get(f[2], ("", "", ""))
                top_rows.append([d, label, int(f[1]), f[2], f[3], nm, city, state])
    write_csv(os.path.join(a.out, "top_items.csv"), ["dataset", "list", "rank", "item", "users", "name", "city", "state"],
              top_rows)

    print("== Results for %s (mean over eligible users):" % d)
    for r in metric_rows:
        print("h=%-3s %-11s users=%-7s recall=%s  ndcg=%s  fallback-slots=%s  items-recommended=%s"
              % (r[0], r[1], r[2], r[3], r[4], r[6], r[8]))
    print("\n== ItemCF minus baseline (mean difference and 95% bootstrap interval):")
    for r in imp_rows:
        print("h=%-3s vs %-11s %-7s %s  [%s, %s]" % (r[0], r[1], r[2], r[3], r[4], r[5]))
    print("\nCSV files in %s" % a.out)


if __name__ == "__main__":
    main()
