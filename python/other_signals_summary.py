"""KuaiRand only: one table over the like run and the runs of scripts/08_other_signals.sh.

    python other_signals_summary.py <output csv> <result folder of the like run> <result folder of another run>...

Each result folder holds the six CSV files of evaluate.py and significance.csv (scripts/09_tests.sh). One row per
run and h: size of the experiment, hit rate and Recall@20 of the three methods, and ItemCF minus recent popularity
(Recall@20) with its bootstrap interval and the Holm-adjusted Wilcoxon p value.
"""
import csv
import os
import sys


def read(folder, name):
    with open(os.path.join(folder, name), encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def main():
    out, folders = sys.argv[1], sys.argv[2:]
    rows = []
    for f in folders:
        st = {r["statistic"]: r["value"] for r in read(f, "dataset_stats.csv")}
        m = {(r["h"], r["method"]): r for r in read(f, "metrics.csv")}
        imp = {(r["h"], r["baseline"], r["metric"]): r for r in read(f, "improvement.csv")}
        sig = {(r["h"], r["comparison"], r["metric"]): r for r in read(f, "significance.csv")}
        name = read(f, "metrics.csv")[0]["dataset"]
        for h in ("1", "3", "5", "10"):
            i, s = imp[(h, "pop_recent", "recall")], sig[(h, "itemcf_vs_pop_recent", "recall")]
            rows.append({
                "dataset": name, "h": h, "positives": st["interactions"], "cutoff_date": st["cutoff_date"],
                "train_items": st["train_items"], "users_eligible": st["users_eligible"],
                "eligible_targets": st["eligible_targets"], "out_of_catalog_share": st["out_of_catalog_share"],
                "gini_item_popularity": st.get("gini_item_popularity", ""),
                "hit_rate_itemcf": m[(h, "itemcf")]["hit_rate"], "hit_rate_pop_all": m[(h, "pop_all")]["hit_rate"],
                "hit_rate_pop_recent": m[(h, "pop_recent")]["hit_rate"],
                "recall_itemcf": m[(h, "itemcf")]["recall_at_20"], "recall_pop_all": m[(h, "pop_all")]["recall_at_20"],
                "recall_pop_recent": m[(h, "pop_recent")]["recall_at_20"],
                "itemcf_fallback_slot_share": m[(h, "itemcf")]["fallback_slot_share"],
                "itemcf_minus_pop_recent_recall": i["mean_difference"], "ci_low": i["ci_low"], "ci_high": i["ci_high"],
                "wilcoxon_p_holm": s["wilcoxon_p_holm"],
            })
    with open(out, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    print("written", out)


if __name__ == "__main__":
    main()
