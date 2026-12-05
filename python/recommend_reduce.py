"""Step 6, Hadoop Streaming job R6b (reducer): top-20 lists of every method and per-user metrics (proposal, step 6).

One group per eligible user. For each history length h in REC_HS:
  itemcf      score(j) = sum over the h most recent history items i of cosine(i, j); the user's training items are
              excluded; top k by score (ties by item ID). If fewer than k items have a score, the list is filled
              from all-time popularity and the number of filled slots is recorded (fallback).
  pop_all     the k most popular training-period items the user has not interacted with.
  pop_recent  the same with recent popularity (filled from all-time popularity if the recent list runs out).
  Yelp extras, when their inputs exist:
  itemcf_tips ItemCF on the same h items plus the user's tips written since the oldest of them (training period).
  pop_checkin the most checked-in businesses of the recent window (filled from all-time popularity).
  pop_group   popularity within the user's group (Yelp: city), the most common group among the h history items
              (ties: the more recent item); filled from all-time popularity.
  itemcf_group ItemCF limited to the user's group: the itemcf scores of items in that group only; filled from the
              group's popularity, then from all-time popularity (separates location from item similarity).
Every method ranks the same candidate pool (training catalog minus the user's complete training history).
Metrics against the user's eligible targets T: recall@k = hits / |T|; NDCG@k = sum over hits of 1/log2(rank + 1),
divided by the same sum for an ideal list.
Side files in the task's folder (Hadoop -files): popularity.txt (MapReduce job R3) and optionally groups.txt.
Output:  M \t user \t h \t method \t recall \t ndcg \t hits \t |T| \t fallback slots \t excluded out-of-catalog
         targets \t user's distinct training items \t mean all-time popularity of the k items \t the k items
"""
import os
import sys

sys.path.insert(0, os.getcwd())     # Hadoop links each shipped file into the task folder; reclib.py is found there
from reclib import Counters, gain, idcg, keyed_groups, lst  # noqa: E402

K = int(os.environ.get("REC_K", "20"))
HS = [int(x) for x in os.environ.get("REC_HS", "1,3,5,10").split(",")]
POP_LIST = int(os.environ.get("REC_POP_LIST", "2000"))
TIPS_ON = os.environ.get("REC_TIPS", "0") == "1"            # the selection step included the users' tips


def load_side(cnt):
    popularity, ranks = {}, {"A": {}, "R": {}, "K": {}}
    with open("popularity.txt") as fh:
        for line in fh:
            f = line.rstrip("\n").split("\t")
            if f[0] == "N":
                popularity[f[1]] = int(f[2])
            elif f[0] in ranks:
                ranks[f[0]][int(f[1])] = f[2]
    if not popularity or not ranks["A"]:
        raise SystemExit("no popularity data in popularity.txt (output of the popularity job)")
    pop_all = [ranks["A"][i] for i in range(1, len(ranks["A"]) + 1)]
    pop_recent = [ranks["R"][i] for i in range(1, len(ranks["R"]) + 1)]
    pop_checkin = [ranks["K"][i] for i in range(1, len(ranks["K"]) + 1)]
    group, group_rank = {}, {}
    if os.path.exists("groups.txt"):
        with open("groups.txt") as fh:
            for line in fh:
                f = line.rstrip("\n").split("\t")
                if len(f) >= 2 and f[1]:
                    group[f[0]] = f[1]
        for item, n in popularity.items():
            g = group.get(item)
            if g is not None and n > 0:
                group_rank.setdefault(g, []).append(item)
        for g in group_rank:
            group_rank[g].sort(key=lambda i: (-popularity[i], i))
            del group_rank[g][POP_LIST:]
    return popularity, pop_all, pop_recent, pop_checkin, group, group_rank


def top(ranking, exclude, start):
    """First K items of the ranking that are not excluded, after the items already in start."""
    out, taken = list(start), set(start)
    for i in ranking:
        if len(out) >= K:
            break
        if i not in exclude and i not in taken:
            out.append(i)
            taken.add(i)
    return out


def add_neighbours(score, neighbours, train):
    if not neighbours:
        return
    for e in neighbours.split(","):
        c = e.rfind(":")
        j = e[:c]
        if j in train:
            continue
        score[j] = score.get(j, 0.0) + float(e[c + 1:])


def rank(score, train, pop_all):
    """Top K by score (ties by item ID), filled from all-time popularity; returns (list, filled slots)."""
    ranked = sorted(score.items(), key=lambda x: (-x[1], x[0]))
    out = [j for j, _ in ranked[:K]]
    before = len(out)
    if len(out) < K:
        out = top(pop_all, train, out)
    return out, len(out) - before


def user_group(hist, h, group):
    n = {}
    order = []
    for p in range(min(h, len(hist))):
        g = group.get(hist[p])
        if g is not None:
            if g not in n:
                order.append(g)
                n[g] = 0
            n[g] += 1
    best, best_n = None, 0
    for g in order:
        if n[g] > best_n:
            best, best_n = g, n[g]
    return best


def main():
    cnt = Counters()
    popularity, pop_all, pop_recent, pop_checkin, group, group_rank = load_side(cnt)
    out = sys.stdout

    def emit(user, h, method, recs, targets, fallback, ooc, n_train):
        hits, dcg, pop = 0, 0.0, 0.0
        for r, item in enumerate(recs):
            if item in targets:
                hits += 1
                dcg += gain(r + 1)
            pop += popularity.get(item, 0)
        recall = hits / float(len(targets))
        ndcg = dcg / idcg(len(targets), K)
        out.write("M\t%s\t%d\t%s\t%.6f\t%.6f\t%d\t%d\t%d\t%s\t%s\t%.4f\t%s\n" % (
            user, h, method, recall, ndcg, hits, len(targets), fallback, ooc, n_train,
            pop / len(recs) if recs else 0.0, ",".join(recs)))

    for user, values in keyed_groups(sys.stdin):
        urow, lists, tip_lists = None, {}, {}
        for v in values:
            if v[0] == "U":
                urow = v[1:]
            elif v[0] == "Q":
                pos, neighbours = v[1], (v[2] if len(v) > 2 else "")
                if pos.startswith("T"):
                    tip_lists[int(pos[1:])] = neighbours
                else:
                    lists[int(pos)] = neighbours
        if urow is None:
            continue                                     # not an eligible user
        n_train, hist, times, targets = urow[0], lst(urow[1]), lst(urow[2]), set(lst(urow[3]))
        train, tips, ooc = set(lst(urow[4])), lst(urow[5]), urow[6]
        if not targets:
            continue
        cnt.add("users_evaluated")

        all_ = top(pop_all, train, [])
        recent = top(pop_recent, train, [])
        recent_fill = 0
        if len(recent) < K:
            before = len(recent)
            recent = top(pop_all, train, recent)
            recent_fill = len(recent) - before
            cnt.add("users_recent_list_completed")
        if len(all_) < K:
            cnt.add("users_short_popularity_list")
        checkin, checkin_fill = None, 0
        if pop_checkin:
            checkin = top(pop_checkin, train, [])
            before = len(checkin)
            if len(checkin) < K:
                checkin = top(pop_all, train, checkin)
            checkin_fill = len(checkin) - before

        for h in HS:
            score = {}
            for p in range(min(h, len(hist))):
                add_neighbours(score, lists.get(p), train)
            icf, filled = rank(score, train, pop_all)
            if filled > 0:
                cnt.add("itemcf_lists_with_fallback_h%d" % h)
            emit(user, h, "itemcf", icf, targets, filled, ooc, n_train)
            emit(user, h, "pop_all", all_, targets, 0, ooc, n_train)
            emit(user, h, "pop_recent", recent, targets, recent_fill, ooc, n_train)
            if TIPS_ON:                                  # the same h reviews plus the tips since the oldest of them
                since = int(times[min(h, len(times)) - 1])
                with_tips = dict(score)
                used = 0
                for j, tip in enumerate(tips):
                    if int(tip[tip.rfind(":") + 1:]) < since:
                        continue
                    used += 1
                    add_neighbours(with_tips, tip_lists.get(j), train)
                if used > 0:
                    cnt.add("users_with_tips_added_h%d" % h)
                    cnt.add("tips_added_h%d" % h, used)
                tl, tf = rank(with_tips, train, pop_all)
                emit(user, h, "itemcf_tips", tl, targets, tf, ooc, n_train)
            if checkin is not None:
                emit(user, h, "pop_checkin", checkin, targets, checkin_fill, ooc, n_train)
            if group:
                g = user_group(hist, h, group)
                local = top(group_rank.get(g, []) if g is not None else [], train, [])
                before = len(local)
                if len(local) < K:
                    local = top(pop_all, train, local)
                if g is None:
                    cnt.add("pop_group_no_group_h%d" % h)
                emit(user, h, "pop_group", local, targets, len(local) - before, ooc, n_train)
                # itemcf_group: the same ItemCF scores, kept only for items in the user's group; filled from the
                # group's popularity, then from all-time popularity (without a group: the plain ItemCF list)
                if g is None:
                    cl, cf = icf, filled
                    cnt.add("itemcf_group_no_group_h%d" % h)
                else:
                    ranked = sorted(((j, s) for j, s in score.items() if group.get(j) == g),
                                    key=lambda x: (-x[1], x[0]))
                    cl = [j for j, _ in ranked[:K]]
                    before = len(cl)
                    if len(cl) < K:
                        cl = top(group_rank.get(g, []), train, cl)
                    if len(cl) < K:
                        cl = top(pop_all, train, cl)
                    cf = len(cl) - before
                    if cf > 0:
                        cnt.add("itemcf_group_lists_with_fallback_h%d" % h)
                emit(user, h, "itemcf_group", cl, targets, cf, ooc, n_train)
    cnt.report()


if __name__ == "__main__":
    main()
