#!/usr/bin/env python3
"""MovieLens metadata helper for the team code (does not change the team code).
MovieLens 32M only. Author: Yujing Jia (owner of the MovieLens dataset). Called by scripts/05_recommend.sh and
scripts/06_collect_rec.sh when DATASET=movielens.

1) groups : movies.csv -> "movieId <TAB> group" lines for ITEM_GROUPS (methods pop_group, itemcf_group)
     python3 movielens_genres.py groups movies.csv > movie_groups.tsv            # group = full genre combination
     python3 movielens_genres.py groups movies.csv --first > movie_groups.tsv    # group = first listed genre
   Movies with "(no genres listed)" get no group.
2) names  : add movie titles and genres to top_items.csv after scripts/06_collect_rec.sh
     python3 movielens_genres.py names movies.csv results/rec_movielens/top_items.csv [--groups movie_groups.tsv]
   Fills the "name" column with the title. With --groups (the file produced by the "groups" mode) it also appends
   a "genres" column: the movie's assigned genre, i.e. the one random genre used for pop_group / itemcf_group.
   The file is rewritten in place.
movies.csv is the MovieLens file (movieId,title,genres; titles may contain commas, so it is read as CSV).
"""
import csv
import random
import sys


def read_movies(path):
    with open(path, newline="", encoding="utf-8") as fh:
        r = csv.reader(fh)
        header = next(r)
        if header[0].strip().lower() != "movieid":          # no header line: treat it as data
            yield header
        for row in r:
            if len(row) >= 3:
                yield row


def groups(path, first, rnd, seed, keep_imax):
    n = 0
    counts = {}
    w = sys.stdout.write
    for mid, _title, genres in read_movies(path):
        g = genres.strip()
        if not g or g == "(no genres listed)":
            continue
        if rnd:
            cand = g.split("|")
            if not keep_imax and len(cand) > 1:
                cand = [c for c in cand if c != "IMAX"] or cand
            g = random.Random(f"{seed}-{mid.strip()}").choice(cand)
        elif first:
            g = g.split("|")[0]
        counts[g] = counts.get(g, 0) + 1
        w(f"{mid.strip()}\t{g}\n")
        n += 1
    sys.stderr.write(f"{n} movies with a group, {len(counts)} distinct groups\n")


def names(path, top_csv, groups_path=None):
    """Fill "name" with the title; with --groups add a "genres" column holding the movie's assigned genre
    (the one random genre used as its group in step 6)."""
    assigned = {}
    if groups_path:
        with open(groups_path, encoding="utf-8") as fh:
            for line in fh:
                p = line.rstrip("\n").split("\t")
                if len(p) >= 2:
                    assigned[p[0]] = p[1]
    titles = {m.strip(): t for m, t, _g in read_movies(path)}
    with open(top_csv, newline="", encoding="utf-8") as fh:
        rows = list(csv.reader(fh))
    head, body = rows[0], rows[1:]
    if groups_path and "genres" not in head:
        head = head + ["genres"]
        body = [r + [""] for r in body]
    i_item, i_name = head.index("item"), head.index("name")
    i_gen = head.index("genres") if groups_path else None
    missing = 0
    for r in body:
        t = titles.get(r[i_item], "")
        missing += not t
        r[i_name] = t
        if i_gen is not None:
            r[i_gen] = assigned.get(r[i_item], "")
    with open(top_csv, "w", newline="", encoding="utf-8") as fh:
        csv.writer(fh).writerows([head] + body)
    print(f"{len(body)} rows updated in {top_csv}; {missing} without a title")


if __name__ == "__main__":
    if len(sys.argv) >= 3 and sys.argv[1] == "groups":
        seed = sys.argv[sys.argv.index("--seed") + 1] if "--seed" in sys.argv else "42"
        groups(sys.argv[2], "--first" in sys.argv, "--random" in sys.argv, seed, "--keep-imax" in sys.argv)
    elif len(sys.argv) >= 4 and sys.argv[1] == "names":
        grp = sys.argv[sys.argv.index("--groups") + 1] if "--groups" in sys.argv else None
        names(sys.argv[2], sys.argv[3], grp)
    else:
        sys.exit(__doc__)
