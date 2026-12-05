-- Step 5 (Trino), part 1: tables over the HDFS folders written by the cleaning jobs.
-- Each table has one column holding a whole text line; the query splits the line at the tab characters, so any
-- Trino version reads the files without special table properties. The tables are external: they read the folder
-- at query time and never delete it. A table's name ends with a short code of its folder, so a different input
-- folder gets its own table and no table ever has to be dropped. {{...}} values come from python/render_sql.py.
CREATE SCHEMA IF NOT EXISTS {{SCHEMA}};
CREATE TABLE IF NOT EXISTS {{SCHEMA}}.{{IN_TABLE}} (line varchar)
WITH (external_location = '{{INPUT_URI}}', format = 'TEXTFILE');
-- @tips-begin
CREATE TABLE IF NOT EXISTS {{SCHEMA}}.{{TIPS_TABLE}} (line varchar)
WITH (external_location = '{{TIPS_URI}}', format = 'TEXTFILE');
-- @tips-end
SELECT count(*) AS lines FROM {{SCHEMA}}.{{IN_TABLE}};
