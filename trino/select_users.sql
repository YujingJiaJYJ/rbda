-- Step 5 (Trino), part 2: select the eligible users and extract their histories (proposal, step 5).
--   * training = interactions before t*, test = at or after t*; a repeat visit counts once (latest time kept)
--   * a user needs at least {{MIN_TRAIN}} distinct training items
--   * eligible test targets: items the user interacts with after t* that are (a) absent from the user's training
--     history and (b) in the training catalog (some user interacted with them before t*)
--   * eligible user = enough training items and at least one eligible target; the same users and targets are used
--     for every history length h
--   * history = the user's {{MAXH}} most recent distinct training items (ties by item ID); the first h of them are
--     the history of length h
-- One output row per user with at least {{MIN_TRAIN}} training items (eligible or not, for the excluded-target
-- counts), tab-separated:
--   U, user, distinct training items, eligible (1/0), eligible targets, repeat test items, test items not in the
--   catalog, history, history times, targets, all training items, tips ("item:time", training period, at most 10)
WITH raw AS (
    SELECT split_part(line, chr(9), 1) AS user_id,
           split_part(line, chr(9), 2) AS item_id,
           try_cast(trim(split_part(line, chr(9), 3)) AS bigint) AS ts
    FROM {{SCHEMA}}.{{IN_TABLE}}
),
clean AS (                                   -- the same validity rules as the MapReduce jobs
    SELECT user_id, item_id, {{TS}} AS ts
    FROM raw
    WHERE user_id IS NOT NULL AND item_id IS NOT NULL AND ts IS NOT NULL
      AND user_id <> '' AND item_id <> ''
      AND strpos(user_id, ',') = 0 AND strpos(user_id, ':') = 0 AND strpos(user_id, ' ') = 0
      AND strpos(item_id, ',') = 0 AND strpos(item_id, ':') = 0 AND strpos(item_id, ' ') = 0
),
train AS (
    SELECT user_id, item_id, max(ts) AS last_ts
    FROM clean
    WHERE ts < {{CUTOFF}}
    GROUP BY user_id, item_id
),
catalog AS (
    SELECT DISTINCT item_id FROM train
),
active AS (
    SELECT user_id, count(*) AS n_train
    FROM train
    GROUP BY user_id
    HAVING count(*) >= {{MIN_TRAIN}}
),
test AS (
    SELECT DISTINCT c.user_id, c.item_id
    FROM clean c JOIN active a ON a.user_id = c.user_id
    WHERE c.ts >= {{CUTOFF}}
),
cand AS (
    SELECT t.user_id, t.item_id,
           CASE WHEN tr.item_id IS NOT NULL THEN 'repeat'
                WHEN ca.item_id IS NULL THEN 'ooc'
                ELSE 'target' END AS kind
    FROM test t
    LEFT JOIN train tr ON tr.user_id = t.user_id AND tr.item_id = t.item_id
    LEFT JOIN catalog ca ON ca.item_id = t.item_id
),
tg AS (
    SELECT user_id,
           count(*) FILTER (WHERE kind = 'target') AS n_targets,
           count(*) FILTER (WHERE kind = 'repeat') AS n_repeat,
           count(*) FILTER (WHERE kind = 'ooc') AS n_ooc,
           array_join(array_agg(item_id ORDER BY item_id) FILTER (WHERE kind = 'target'), ',') AS targets
    FROM cand
    GROUP BY user_id
),
ranked AS (
    SELECT tr.user_id, tr.item_id, tr.last_ts,
           row_number() OVER (PARTITION BY tr.user_id ORDER BY tr.last_ts DESC, tr.item_id) AS pos
    FROM train tr JOIN tg ON tg.user_id = tr.user_id AND tg.n_targets > 0
),
hist AS (
    SELECT user_id,
           array_join(array_agg(item_id ORDER BY pos) FILTER (WHERE pos <= {{MAXH}}), ',') AS history,
           array_join(array_agg(CAST(last_ts AS varchar) ORDER BY pos) FILTER (WHERE pos <= {{MAXH}}), ',')
               AS history_times,
           array_join(array_agg(item_id ORDER BY pos), ',') AS train_items
    FROM ranked
    GROUP BY user_id
)
-- @tips-begin
, tipraw AS (
    SELECT split_part(line, chr(9), 1) AS user_id,
           split_part(line, chr(9), 2) AS item_id,
           try_cast(trim(split_part(line, chr(9), 3)) AS bigint) AS ts
    FROM {{SCHEMA}}.{{TIPS_TABLE}}
),
tiplast AS (                                 -- tips of the training period only; one per user and item (latest)
    SELECT user_id, item_id, max({{TS}}) AS ts
    FROM tipraw
    WHERE user_id IS NOT NULL AND item_id IS NOT NULL AND ts IS NOT NULL
      AND user_id <> '' AND item_id <> ''
      AND strpos(user_id, ',') = 0 AND strpos(user_id, ':') = 0 AND strpos(user_id, ' ') = 0
      AND strpos(item_id, ',') = 0 AND strpos(item_id, ':') = 0 AND strpos(item_id, ' ') = 0
      AND {{TS}} < {{CUTOFF}}
    GROUP BY user_id, item_id
),
tipranked AS (
    SELECT t.user_id, t.item_id, t.ts,
           row_number() OVER (PARTITION BY t.user_id ORDER BY t.ts DESC, t.item_id) AS r
    FROM tiplast t JOIN tg ON tg.user_id = t.user_id AND tg.n_targets > 0
),
tips AS (
    SELECT user_id,
           array_join(array_agg(item_id || ':' || CAST(ts AS varchar) ORDER BY r), ',') AS tips
    FROM tipranked
    WHERE r <= 10
    GROUP BY user_id
)
-- @tips-end
SELECT 'U' AS tag, a.user_id, a.n_train,
       CASE WHEN coalesce(tg.n_targets, 0) > 0 THEN 1 ELSE 0 END AS eligible,
       coalesce(tg.n_targets, 0) AS n_targets,
       coalesce(tg.n_repeat, 0) AS n_repeat,
       coalesce(tg.n_ooc, 0) AS n_ooc,
       coalesce(h.history, '') AS history,
       coalesce(h.history_times, '') AS history_times,
       coalesce(tg.targets, '') AS targets,
       coalesce(h.train_items, '') AS train_items,
       {{TIPS_COL}} AS tips
FROM active a
LEFT JOIN tg ON tg.user_id = a.user_id
LEFT JOIN hist h ON h.user_id = a.user_id
{{TIPS_JOIN}}
ORDER BY a.user_id
