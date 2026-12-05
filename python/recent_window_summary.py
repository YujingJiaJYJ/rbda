"""KuaiRand only, step 7 extra (Python): one table comparing the length of the recent-popularity window.

    python3 recent_window_summary.py <out.csv> <result folder> [<result folder> ...]

Each result folder is one run of scripts/06_collect_rec.sh (results/rec_kuairand for the 7-day window of the proposal,
results/rec_kuairand_recent<d>d for the other windows of scripts/07_recent_window.sh). From each folder it reads
  dataset_stats.csv   the window length (recent_window_days) and how many items the window contains (recent_items)
  metrics.csv         mean Recall@20, NDCG@20 and hit rate of recent popularity (the same at every h)
  improvement.csv     ItemCF minus recent popularity at every h, with the 95% bootstrap interval
and writes one row per window and h. Only the recent-popularity baseline changes between the runs: the cutoff, the
users, their targets, ItemCF and all-time popularity are the same, so the rows can be compared directly.
"""
import csv
import os
import sys


def read(folder, name):
    with open(os.path.join(folder, name), encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def main():
    out_path, folders = sys.argv[1], sys.argv[2:]
    rows = []
    for folder in folders:
        stats = {r["statistic"]: r["value"] for r in read(folder, "dataset_stats.csv")}
        days = int(stats["recent_window_days"])
        metrics = {(int(r["h"]), r["method"]): r for r in read(folder, "metrics.csv")}
        diff = {}
        for r in read(folder, "improvement.csv"):
            if r["baseline"] == "pop_recent":
                diff[(int(r["h"]), r["metric"])] = r
        for h in sorted({h for h, _ in metrics}):
            pr = metrics[(h, "pop_recent")]
            rec = diff[(h, "recall")]
            ndcg = diff[(h, "ndcg")]
            rows.append([days, stats["recent_items"], h, pr["recall_at_20"], pr["ndcg_at_20"], pr["hit_rate"],
                         metrics[(h, "itemcf")]["recall_at_20"], metrics[(h, "pop_all")]["recall_at_20"],
                         rec["mean_difference"], rec["ci_low"], rec["ci_high"],
                         ndcg["mean_difference"], ndcg["ci_low"], ndcg["ci_high"]])
    rows.sort(key=lambda r: (r[0], r[2]))
    with open(out_path, "w", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh, lineterminator="\n")
        w.writerow(["dataset", "recent_window_days", "recent_items", "h", "pop_recent_recall_at_20",
                    "pop_recent_ndcg_at_20", "pop_recent_hit_rate", "itemcf_recall_at_20", "pop_all_recall_at_20",
                    "itemcf_minus_pop_recent_recall", "recall_ci_low", "recall_ci_high",
                    "itemcf_minus_pop_recent_ndcg", "ndcg_ci_low", "ndcg_ci_high"])
        for r in rows:
            w.writerow(["kuairand"] + r)
    print("wrote %d rows to %s" % (len(rows), out_path))


if __name__ == "__main__":
    main()
