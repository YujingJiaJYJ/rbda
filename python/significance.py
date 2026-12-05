"""KuaiRand addition to step 7: classical paired tests next to the team's bootstrap intervals.

    python significance.py <per-user metrics file (M lines of job R6b)> <output csv> [dataset name]

evaluate.py (team code) reports the mean difference ItemCF - baseline with a 95% paired bootstrap interval. This
script adds, for the same user-level differences, the tests a statistics course would use, and says how large a
difference the sample could have found:
  paired t-test           t, two-sided p, 95% t interval (assumes the mean difference is roughly normal)
  Wilcoxon signed-rank    non-parametric; users with difference 0 are left out (Wilcoxon's rule); exact p from the
                          permutation distribution of the ranks when at most 60 users differ, else normal approximation
  sign test               only the direction: users where ItemCF is better vs worse (exact binomial)
  McNemar (exact)         hit or no hit in the top 20: users hit only by ItemCF vs only by the baseline
  Holm                    every p value adjusted over all rows of the file (one family per test)
  cohen_dz, skewness      effect size and shape of the differences
  mde_80                  smallest true mean difference the paired t-test finds with 80% power at alpha 0.05
                          (1.96 + 0.84) * sd / sqrt(n)
  users_needed_80         users needed for 80% power if the true difference were the observed one
Comparisons: ItemCF vs pop_all and pop_recent at each h (as improvement.csv), and ItemCF at h = 3, 5, 10 vs ItemCF
at h = 1 (does more history help ItemCF?). Pure Python (no SciPy needed on the cluster).
"""
import csv
import math
import sys
from collections import defaultdict

Z975, Z80 = 1.959963985, 0.841621234


# ---------- distributions ----------
def norm_sf(z):
    return 0.5 * math.erfc(z / math.sqrt(2))


def betacf(a, b, x):
    """Continued fraction of the incomplete beta function (Lentz)."""
    tiny, qab, qap, qam = 1e-300, a + b, a + 1, a - 1
    c, d = 1.0, 1 - qab * x / qap
    d = 1 / (d if abs(d) > tiny else tiny)
    h = d
    for m in range(1, 300):
        m2 = 2 * m
        aa = m * (b - m) * x / ((qam + m2) * (a + m2))
        d = 1 + aa * d
        d = 1 / (d if abs(d) > tiny else tiny)
        c = 1 + aa / c
        c = c if abs(c) > tiny else tiny
        h *= d * c
        aa = -(a + m) * (qab + m) * x / ((a + m2) * (qap + m2))
        d = 1 + aa * d
        d = 1 / (d if abs(d) > tiny else tiny)
        c = 1 + aa / c
        c = c if abs(c) > tiny else tiny
        dl = d * c
        h *= dl
        if abs(dl - 1) < 1e-14:
            break
    return h


def betainc(a, b, x):
    if x <= 0:
        return 0.0
    if x >= 1:
        return 1.0
    lb = math.lgamma(a + b) - math.lgamma(a) - math.lgamma(b) + a * math.log(x) + b * math.log(1 - x)
    if x < (a + 1) / (a + b + 2):
        return math.exp(lb) * betacf(a, b, x) / a
    return 1 - math.exp(lb) * betacf(b, a, 1 - x) / b


def t_two_sided_p(t, df):
    return betainc(df / 2.0, 0.5, df / (df + t * t))


def t_quantile_975(df):
    lo, hi = 0.0, 50.0
    for _ in range(100):
        mid = (lo + hi) / 2
        if t_two_sided_p(mid, df) > 0.05:
            lo = mid
        else:
            hi = mid
    return (lo + hi) / 2


def comb(n, k):                                       # math.comb needs Python 3.8; some nodes run 3.6
    return math.factorial(n) // (math.factorial(k) * math.factorial(n - k))


def binom_two_sided(k, n):
    """Exact two-sided sign/McNemar test: 2 * P(X <= min(k, n - k)), X ~ Bin(n, 1/2)."""
    if n == 0:
        return 1.0
    m = min(k, n - k)
    tail = sum(comb(n, i) for i in range(m + 1)) / 2.0 ** n
    return min(1.0, 2 * tail)


def wilcoxon(d):
    """Two-sided Wilcoxon signed-rank p; zeros dropped; midranks for ties. Returns (p, method, users used)."""
    nz = [x for x in d if x != 0]
    n = len(nz)
    if n == 0:
        return 1.0, "no_difference", 0
    order = sorted(range(n), key=lambda i: abs(nz[i]))
    ranks2 = [0] * n                                  # twice the midrank, an integer
    i = 0
    while i < n:
        j = i
        while j + 1 < n and abs(nz[order[j + 1]]) == abs(nz[order[i]]):
            j += 1
        for k in range(i, j + 1):
            ranks2[order[k]] = i + j + 2              # 2 * ((i + 1) + (j + 1)) / 2
        i = j + 1
    w2 = sum(r for r, x in zip(ranks2, nz) if x > 0)
    total2 = sum(ranks2)
    if n <= 60:                                       # exact: all 2^n sign patterns, counted by rank sum
        dist = defaultdict(int)
        dist[0] = 1
        for r in ranks2:
            new = defaultdict(int)
            for s, c in dist.items():
                new[s] += c
                new[s + r] += c
            dist = new
        allc = 2.0 ** n
        lower = sum(c for s, c in dist.items() if s <= w2) / allc
        upper = sum(c for s, c in dist.items() if s >= w2) / allc
        return min(1.0, 2 * min(lower, upper)), "exact", n
    var = sum((r / 2.0) ** 2 for r in ranks2) / 4.0   # normal approximation, variance with the tie correction
    z = (w2 / 2.0 - total2 / 4.0) / math.sqrt(var)
    return min(1.0, 2 * norm_sf(abs(z))), "normal", n


def holm(ps):
    order = sorted(range(len(ps)), key=lambda i: ps[i])
    out, running = [0.0] * len(ps), 0.0
    for rank, i in enumerate(order):
        running = max(running, min(1.0, (len(ps) - rank) * ps[i]))
        out[i] = running
    return out


# ---------- data ----------
def read_metrics(path):
    """user -> (h, method) -> (recall, ndcg, hit)"""
    data = defaultdict(dict)
    with open(path) as fh:
        for line in fh:
            f = line.rstrip("\n").split("\t")
            if f[0] != "M":
                continue
            data[f[1]][(int(f[2]), f[3])] = (float(f[4]), float(f[5]), int(f[6]) > 0)
    return data


def compare(data, a, b, x):
    users = sorted(u for u in data if a in data[u] and b in data[u])
    d = [data[u][a][x] - data[u][b][x] for u in users]
    hit_a = sum(1 for u in users if data[u][a][2] and not data[u][b][2])
    hit_b = sum(1 for u in users if data[u][b][2] and not data[u][a][2])
    n = len(d)
    mean = sum(d) / n
    sd = math.sqrt(sum((v - mean) ** 2 for v in d) / (n - 1)) if n > 1 else 0.0
    se = sd / math.sqrt(n) if n else 0.0
    if se > 0:
        t = mean / se
        tp = t_two_sided_p(t, n - 1)
        tq = t_quantile_975(n - 1)
        skew = (sum((v - mean) ** 3 for v in d) / n) / (sum((v - mean) ** 2 for v in d) / n) ** 1.5
    else:
        t, tp, tq, skew = 0.0, 1.0, 0.0, 0.0
    wp, wm, wn = wilcoxon(d)
    better = sum(1 for v in d if v > 0)
    worse = sum(1 for v in d if v < 0)
    return {
        "users": n, "mean_difference": mean, "sd_difference": sd,
        "users_itemcf_better": better, "users_itemcf_worse": worse, "users_tied": n - better - worse,
        "t_stat": t, "t_p": tp, "t_ci_low": mean - tq * se, "t_ci_high": mean + tq * se,
        "wilcoxon_p": wp, "wilcoxon_method": wm, "wilcoxon_users": wn,
        "sign_p": binom_two_sided(better, better + worse),
        "hit_itemcf_only": hit_a, "hit_baseline_only": hit_b, "mcnemar_p": binom_two_sided(hit_a, hit_a + hit_b),
        "cohen_dz": mean / sd if sd > 0 else 0.0, "skewness": skew,
        "mde_80": (Z975 + Z80) * se,
        "users_needed_80": (int(math.ceil(((Z975 + Z80) * sd / abs(mean)) ** 2)) if mean != 0 else ""),
    }


def main():
    path, out = sys.argv[1], sys.argv[2]
    dataset = sys.argv[3] if len(sys.argv) > 3 else "kuairand"
    data = read_metrics(path)
    hs = sorted({h for u in data for h, _ in data[u]})
    rows = []
    for h in hs:
        for base in ("pop_all", "pop_recent"):
            for x, metric in enumerate(("recall", "ndcg")):
                rows.append(dict(h=h, comparison="itemcf_vs_" + base, metric=metric,
                                 **compare(data, (h, "itemcf"), (h, base), x)))
    for h in hs[1:]:
        for x, metric in enumerate(("recall", "ndcg")):
            rows.append(dict(h=h, comparison="itemcf_vs_itemcf_h%d" % hs[0], metric=metric,
                             **compare(data, (h, "itemcf"), (hs[0], "itemcf"), x)))
    for test in ("t_p", "wilcoxon_p", "sign_p", "mcnemar_p"):
        for r, p in zip(rows, holm([r[test] for r in rows])):
            r[test + "_holm"] = p
    cols = ["h", "comparison", "metric", "users", "mean_difference", "sd_difference", "users_itemcf_better",
            "users_itemcf_worse", "users_tied", "t_stat", "t_p", "t_p_holm", "t_ci_low", "t_ci_high",
            "wilcoxon_users", "wilcoxon_method", "wilcoxon_p", "wilcoxon_p_holm", "sign_p", "sign_p_holm",
            "hit_itemcf_only", "hit_baseline_only", "mcnemar_p", "mcnemar_p_holm", "cohen_dz", "skewness",
            "mde_80", "users_needed_80"]
    with open(out, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["dataset"] + cols)
        for r in rows:
            w.writerow([dataset] + [("%.6f" % r[c]) if isinstance(r[c], float) else r[c] for c in cols])
    print("significance tests written to", out)


if __name__ == "__main__":
    main()
