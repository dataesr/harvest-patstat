"""
Manual corrections in isin / cols / vals format (one or several Excel sheets).
"""
import os
import re

import numpy as np
import pandas as pd

from patstat.participants.columns import ID_COLS

CORRECTIONS_SHEET = "corrections_familles_brevets_py"


RE_KEY = re.compile(r"\w{2}.+_.+_.+_.+")

# an Excel cell holds at most 32,767 characters: beyond that, the text is cut (lost keys, last key
# truncated); MAX_KEYS_PER_ROW keys (~30 characters each) stay well below
EXCEL_CELL_LIMIT = 32767
MAX_KEYS_PER_ROW = 1000


def split_corrections(corrections: pd.DataFrame, max_keys: int = MAX_KEYS_PER_ROW) -> pd.DataFrame:
    """isin / cols / vals rows with more than max_keys keys split into consecutive rows with the same cols / vals
    (the row order, hence the "last row wins" rule, is kept); other columns copied"""
    output = []
    for _, row in corrections.iterrows():
        isin = row["isin"] if isinstance(row["isin"], str) else ""
        keys = [c for c in isin.split("|") if c.strip()]
        if len(keys) <= max_keys:
            output.append(row.to_dict())
            continue
        for start in range(0, len(keys), max_keys):
            output.append(dict(row.to_dict(), isin="|".join(keys[start:start + max_keys])))
    return pd.DataFrame(output, columns=corrections.columns)


def load_corrections(path) -> pd.DataFrame:
    """
    manual corrections in long format (key_appln_nr_person, column, value, group);
    path: a file or a list of files (later files override earlier ones);
    a key present in several rows with different values takes those of the last row;
    warns about full isin cells (Excel limit: text cut, keys lost)
    """
    paths = [path] if isinstance(path, str) else [c for c in path if c and os.path.exists(c)]
    chunks = []
    for c in paths:
        m = pd.read_excel(c, engine="openpyxl", sheet_name=CORRECTIONS_SHEET,
                          dtype={"isin": str, "cols": str, "vals": str})[["isin", "cols", "vals"]].fillna("")
        chunks.append(m.assign(file=os.path.basename(c), row=m.index + 2))
    corrections = pd.concat(chunks, ignore_index=True)
    full = corrections.loc[corrections["isin"].str.len() >= EXCEL_CELL_LIMIT]
    if len(full):
        print(f"   WARNING: {len(full)} isin cells at {EXCEL_CELL_LIMIT} characters (Excel limit, text "
              f"cut, keys lost): " + ", ".join(f"{f} row {n}" for f, n in zip(full["file"], full["row"])),
              flush=True)
        print(f"   -> split these rows into rows of at most {MAX_KEYS_PER_ROW} keys "
              f"(patstat.participants.corrections.split_corrections)", flush=True)
    rows = []
    malformed = []
    for group, (isin, cols, vals, file_name, num) in enumerate(
            corrections[["isin", "cols", "vals", "file", "row"]].itertuples(index=False)):
        columns = cols.split("|")
        values = vals.split("|") if vals else [""] * len(columns)
        if len(values) != len(columns):
            print(f"   correction ignored ({file_name} row {num}): {len(columns)} columns, {len(values)} values",
                  flush=True)
            continue
        for key in isin.replace("₀", "_0").replace("\n", "").split("|"):
            key = key.strip()
            if not key:
                continue
            if not RE_KEY.fullmatch(key):
                malformed.append(key)
                continue
            rows += [(key, col.strip(), val.strip(), group) for col, val in zip(columns, values)]
    long = pd.DataFrame(rows, columns=["key_appln_nr_person", "column", "value", "group"])
    contradictions = long.groupby(["key_appln_nr_person", "column"])["value"].nunique()
    contradictions = contradictions[contradictions > 1].index.get_level_values(0).unique()
    if len(contradictions) > 0:
        print(f"   {len(contradictions)} keys corrected with contradictory values (last row kept): "
              f"{', '.join(contradictions[:5])}", flush=True)
    if malformed:
        print(f"   {len(malformed)} malformed keys ignored: {', '.join(malformed[:10])}", flush=True)
    return long.drop_duplicates(["key_appln_nr_person", "column"], keep="last")


def apply_corrections(part: pd.DataFrame, corrections: pd.DataFrame) -> pd.DataFrame:
    """
    replaces the corrected values; adds manual_correction (corrected columns, between |) and
    manual_group (correction row when it gives a name or an identifier, -1 otherwise)
    """
    df = part.copy()
    known = corrections.loc[corrections["column"].isin(df.columns)]
    unknown = set(corrections["column"]) - set(df.columns)
    if unknown:
        print(f"   unknown columns ignored: {', '.join(sorted(unknown))}", flush=True)
    position = pd.Series(np.arange(len(df)), index=df["key_appln_nr_person"].values)
    position = position[~position.index.duplicated()]
    known = known.loc[known["key_appln_nr_person"].isin(position.index)]
    absent = corrections["key_appln_nr_person"].nunique() - known["key_appln_nr_person"].nunique()
    print(f"   {known['key_appln_nr_person'].nunique()} rows corrected ({absent} corrected keys missing "
          f"from the data)", flush=True)
    for col, g in known.groupby("column"):
        idx = position[g["key_appln_nr_person"]].values
        values = g["value"].replace("", np.nan).values
        if df[col].dtype != object:
            df[col] = df[col].astype(object)
        df.iloc[idx, df.columns.get_loc(col)] = values
        print(f"   {col}: {len(g)} values", flush=True)
    columns = known.groupby("key_appln_nr_person")["column"].agg(lambda s: "|" + "|".join(sorted(s)) + "|")
    df["manual_correction"] = df["key_appln_nr_person"].map(columns).fillna("")
    identity = known["column"].eq("name_corrected") | (known["column"].isin(ID_COLS) & (known["value"] != ""))
    # as for the values, the last correction row of the key wins
    groups = known.loc[identity].drop_duplicates("key_appln_nr_person", keep="last").set_index(
        "key_appln_nr_person")["group"]
    df["manual_group"] = df["key_appln_nr_person"].map(groups).fillna(-1).astype(int)
    return df


def _manual(df: pd.DataFrame, col: str) -> pd.Series:
    """rows whose column was corrected manually"""
    return df["manual_correction"].str.contains(f"|{col}|", regex=False)
