# Change: MovieLens genres (only when DATASET=movielens)

Nothing changes for Yelp, Amazon or KuaiRand: every added line is inside `if [ "$DATASET" = "movielens" ]`,
and `java/`, `python/`, `trino/` are untouched (same code stamp, so no existing run is redone).
Tested: Yelp's six CSV files are byte-identical to the original code.

| file | added (MovieLens only) |
|---|---|
| `scripts/05_recommend.sh` | with `MOVIES=<movies.csv>` (and `GENRE_SEED`, default 42): each movie gets one of its genres at random (seed fixed; "IMAX" skipped when the movie has other genres) as its group for `pop_group` / `itemcf_group`. If the groups change (another seed), only R6b reruns. |
| `scripts/06_collect_rec.sh` | `top_items.csv`: `name` = title, new column `genres` = the movie's assigned genre (the group used in step 6). Uses the `MOVIES` recorded by step 6, or `MOVIES=...` given here. |
| `python/movielens_genres.py` | the helper both scripts call |

Run:

    MOVIES=~/movielens/data/movies.csv DATASET=movielens INPUT=... REC=... bash scripts/05_recommend.sh
    DATASET=movielens REC=... bash scripts/06_collect_rec.sh

## Neutral jar name
The jar built by `scripts/00_build.sh` is now `rec-mr.jar` (was `yelp-mr.jar`); only `00_build.sh` and `00_config.sh` mention it.
The jar content is identical. The comments in `java/src/rec/*.java` still say `yelp-mr.jar`: they are left alone because
any edit under java/, python/ or trino/ changes the code stamp and would make every finished step run again.
