"""
Compares two part_init files (separator |) row by row, by key_appln_nr_person, without loading
both whole files into memory:
1. hash of each row, read in chunks of 500,000 rows;
2. added keys, removed keys, common keys whose hash differs;
3. re-reading of the modified rows only and column-by-column comparison;
4. CSV outputs: <prefix>_by_column.csv, _kind.csv, _changes.csv, _detail.csv,
   _added_keys.csv, _removed_keys.csv.
Prints counts only.

    .venv/bin/python scripts/compare_part_init.py NEW.csv OLD.csv /path/output_prefix
"""
import sys

import numpy as np
import pandas as pd

KEY = "key_appln_nr_person"
READ = dict(sep="|", dtype=str, keep_default_na=False, chunksize=500_000, encoding="utf-8")


def hashes(path: str) -> pd.DataFrame:
    """one row per row of the file: key and hash of all the columns"""
    chunks = [pd.DataFrame({KEY: ch[KEY].values, "h": pd.util.hash_pandas_object(ch, index=False).values})
                for ch in pd.read_csv(path, **READ)]
    return pd.concat(chunks, ignore_index=True)


def rows(path: str, keys: set) -> pd.DataFrame:
    """rows of the file whose key is in keys"""
    return pd.concat([ch[ch[KEY].isin(keys)] for ch in pd.read_csv(path, **READ)], ignore_index=True)


def compare(new: str, old: str, prefix: str) -> None:
    n, a = hashes(new), hashes(old)
    print(f"rows: new {len(n):,} / old {len(a):,}")
    print(f"duplicate keys: new {n[KEY].duplicated().sum():,} / old {a[KEY].duplicated().sum():,}")
    kn, ka = set(n[KEY]), set(a[KEY])
    added, removed = kn - ka, ka - kn
    print(f"added keys {len(added):,}; removed {len(removed):,}; common {len(kn & ka):,}")

    # common keys whose set of hashes differs (handles duplicate keys)
    gn = n[n[KEY].isin(ka)].groupby(KEY)["h"].apply(lambda s: tuple(sorted(s)))
    ga = a[a[KEY].isin(kn)].groupby(KEY)["h"].apply(lambda s: tuple(sorted(s)))
    diff_keys = set(gn.index[gn != ga.reindex(gn.index)])
    print(f"modified common keys {len(diff_keys):,}; identical {len(gn) - len(diff_keys):,}")
    del n, a, gn, ga

    # column-by-column comparison, on keys present only once on each side
    ln, la = rows(new, diff_keys), rows(old, diff_keys)
    un = ln[~ln[KEY].duplicated(keep=False)].set_index(KEY)
    ua = la[~la[KEY].duplicated(keep=False)].set_index(KEY)
    common = un.index.intersection(ua.index)
    columns = [c for c in un.columns if c in ua.columns]
    un, ua = un.loc[common, columns], ua.loc[common, columns]
    mask = un.ne(ua)
    print(f"keys compared column by column {len(common):,} "
          f"(duplicates, set aside: {len(diff_keys) - len(common):,})")

    # long detail: key, column, old value, new value
    pos = np.argwhere(mask.values)
    detail = pd.DataFrame({KEY: common[pos[:, 0]], "column": mask.columns[pos[:, 1]],
                           "old": ua.values[pos[:, 0], pos[:, 1]], "new": un.values[pos[:, 0], pos[:, 1]]})
    detail["kind"] = np.select([detail["new"] == "", detail["old"] == ""], ["emptied", "added"],
                               "replaced")
    kind = detail.pivot_table(index="column", columns="kind", values=KEY, aggfunc="size", fill_value=0)
    kind["total"] = kind.sum(axis=1)
    kind = kind.sort_values("total", ascending=False)
    print(f"total differences {len(detail):,}")
    print(kind.to_string())

    counts = (detail.groupby(["column", "old", "new"]).size().rename("nb").reset_index()
              .sort_values("nb", ascending=False))
    mask.sum().rename("nb_differences").to_csv(f"{prefix}_by_column.csv", sep="|")
    kind.to_csv(f"{prefix}_kind.csv", sep="|")
    counts.to_csv(f"{prefix}_changes.csv", sep="|", index=False)
    detail.to_csv(f"{prefix}_detail.csv", sep="|", index=False)
    pd.Series(sorted(added), name=KEY, dtype=str).to_csv(f"{prefix}_added_keys.csv", index=False)
    pd.Series(sorted(removed), name=KEY, dtype=str).to_csv(f"{prefix}_removed_keys.csv", index=False)
    print(f"written: {prefix}_*.csv")


if len(sys.argv) != 4:
    sys.exit(__doc__)
compare(*sys.argv[1:4])
