"""Fills in a Trino SQL template:  python3 render_sql.py <template.sql> <out.sql> KEY=value ...

{{KEY}} placeholders are replaced by the values given. The lines between "-- @tips-begin" and "-- @tips-end" are kept
only when TIPS_URI is not empty (the optional Yelp tips). A placeholder without a value stops with an error.
"""
import re
import sys


def main():
    src, dst = sys.argv[1], sys.argv[2]
    values = dict(a.split("=", 1) for a in sys.argv[3:])
    tips = bool(values.get("TIPS_URI"))
    values.setdefault("TIPS_COL", "coalesce(tp.tips, '')" if tips else "''")
    values.setdefault("TIPS_JOIN", "LEFT JOIN tips tp ON tp.user_id = a.user_id" if tips else "")
    out, keep = [], True
    for line in open(src, encoding="utf-8"):
        s = line.strip()
        if s == "-- @tips-begin":
            keep = tips
            continue
        if s == "-- @tips-end":
            keep = True
            continue
        if keep:
            out.append(line)
    text = "".join(out)
    missing = sorted(set(re.findall(r"{{(\w+)}}", text)) - set(values))
    if missing:
        raise SystemExit("render_sql.py: no value for " + ", ".join(missing))
    text = re.sub(r"{{(\w+)}}", lambda m: values[m.group(1)], text).rstrip()
    if not text.endswith(";"):
        text += ";"
    with open(dst, "w", encoding="utf-8", newline="\n") as fh:
        fh.write(text + "\n")


if __name__ == "__main__":
    main()
