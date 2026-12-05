# Group 7: ItemCF vs. popularity baselines on four datasets

This is the shared code for Yelp, MovieLens 32M, Amazon and KuaiRand. It runs on NYU Dataproc.
The pipeline is Yunzhu's: the Java MapReduce jobs, the Trino user selection, the Python Hadoop Streaming
recommender and the evaluation. The other members' additions are kept in separate files or inside
`DATASET` branches, so every dataset runs the same core algorithm and the results can be compared.

| Who | Dataset | Contribution |
|---|---|---|
| Yunzhu Huang | Yelp | the whole pipeline (steps 3-7), city groups, business names in `top_items.csv` |
| Yujing Jia | MovieLens 32M | MovieLens cleaning step to epoch seconds (`ToEpoch`), genre groups (one random genre per movie, seed 42), titles and genre in `top_items.csv`, neutral jar name |
| Jinmyeong | Amazon | runs the shared code unchanged |
| Chuwen | KuaiRand | input preparation, one-command run, recent-window and other-signal studies, KuaiRand-27K, significance tests |

## Layout

```
java/src/rec/   MapReduce jobs: cutoff, users, popularity, item-item similarity (shared core)
java/src/movielens/  ToEpoch: MovieLens cleaning, UTC date -> epoch seconds (Yujing; not part of the stamp)
trino/          Trino SQL: eligible users (shared core)
python/         Hadoop Streaming recommender and evaluation (shared core, 7 files)
                + dataset helpers: movielens_genres.py (MovieLens); to_tsv.py, signal_*.py, significance.py,
                  item_freshness.py, *_summary.py (KuaiRand)
scripts/        00_config.sh, 00_build.sh   settings and the jar build (rec-mr.jar)
                05_recommend.sh             steps 3-6 (MapReduce + Trino)
                06_collect_rec.sh           step 7 (metrics, bootstrap intervals, the six CSV files)
                trino_check.sh              checks that Trino can read your input
                04_prepare_movielens.sh     MovieLens only (Yujing): cleaned ratings -> cleanEpoch
                04_prepare_input.sh, 07-10, run_kuairand.sh  KuaiRand only (Chuwen)
```

## Input

Every dataset is cleaned into one line per positive interaction, with no header:

```
user <TAB> item <TAB> timestamp
```

The timestamp is an integer Unix epoch in seconds. Use `TIME_UNIT=ms` if yours is in milliseconds.

## Running (from the folder that holds `scripts/`)

```bash
bash scripts/00_build.sh                       # once: builds rec-mr.jar
```

**Yelp** (default folders in `00_config.sh`):
```bash
bash scripts/05_recommend.sh && bash scripts/06_collect_rec.sh
```

**MovieLens** (`MOVIES` is the local `movies.csv`, used for genre groups and titles):
```bash
bash scripts/04_prepare_movielens.sh            # cleaned ratings -> /user/$USER/movielens/cleanEpoch
MOVIES=$HOME/movies.csv DATASET=movielens INPUT=/user/$USER/movielens/cleanEpoch REC=/user/$USER/movielens/rec REDUCERS=20 bash scripts/05_recommend.sh
DATASET=movielens REC=/user/$USER/movielens/rec bash scripts/06_collect_rec.sh
```

**Amazon** (or any other dataset in the format above):
```bash
DATASET=amazon INPUT=/user/$USER/<cleaned folder> REC=/user/$USER/amazon/rec bash scripts/05_recommend.sh
DATASET=amazon REC=/user/$USER/amazon/rec bash scripts/06_collect_rec.sh
```

**KuaiRand** (7-day recent window, all steps plus the tests):
```bash
bash scripts/run_kuairand.sh 2>&1 | tee run_kuairand.log
```

The six CSV files are written to `results/rec_<DATASET>/`: `metrics`, `improvement`, `switchover`, `segments`,
`dataset_stats` and `top_items`. They have the same columns for every dataset, so they can be stacked in Tableau.
If step 5 stops with a Trino permission error, run `bash scripts/trino_check.sh`; it prints the `hdfs dfs -chmod` line you need.

## Rules for changes

- Do not edit `java/src/rec/`, `trino/` or the seven core files in `python/` (`evaluate`, `join_map`, `join_reduce`,
  `reclib`, `recommend_map`, `recommend_reduce`, `render_sql`). They form the code stamp in `05_recommend.sh`.
  Changing them makes every finished step rerun and makes the results of different datasets incomparable.
- Put dataset-specific logic in a new helper file and in an `if [ "$DATASET" = "..." ]` branch of the scripts.
  New files in `python/` do not change the stamp.
- A finished job (with `_SUCCESS` in HDFS) is skipped, so rerunning a script only runs what is missing.
  `REPLACE=1` redoes everything.
