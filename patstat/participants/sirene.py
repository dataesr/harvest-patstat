"""
Sirene history: names of the legal units and name at the date of the family.
"""

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from patstat.participants.formatting import _uniform_case, _vocabulary, format_denomination, format_pm
from patstat.participants.names import normalize_pm
from patstat.participants.paysage import reference_date


def load_denominations(path: str, sirens: set) -> pd.DataFrame:
    """successive names of the requested siren (Sirene history of the legal units, read in chunks)"""
    chunks = []
    for batch in pq.ParquetFile(path).iter_batches(batch_size=500000,
                                                   columns=["siren", "dateDebut", "denominationUniteLegale"]):
        d = batch.to_pandas()
        chunks.append(d.loc[d["siren"].isin(sirens) & d["denominationUniteLegale"].notna()])
    hist = pd.concat(chunks, ignore_index=True).rename(columns={"denominationUniteLegale": "denomination"})
    hist["start"] = pd.to_datetime(hist["dateDebut"], errors="coerce")
    hist = hist.sort_values(["siren", "start"], na_position="first")
    # successive periods with the same name merged
    key = hist["denomination"].apply(normalize_pm)
    hist = hist.loc[key != key.groupby(hist["siren"]).shift()]
    return hist[["siren", "start", "denomination"]].reset_index(drop=True)


def standardize_names(df: pd.DataFrame) -> pd.DataFrame:
    """
    legal entities: common formatting of the harmonized names, including those taken from the manual
    corrections (names in capitals -> title case, legal forms, typographic apostrophes)
    """
    pm = df["type"] == "pm"
    names = df.loc[pm, "name_harmonized"].dropna()
    vocabulary = _vocabulary(pd.concat([df.loc[pm, "name_source"], df.loc[pm, "name_corrected"]]).dropna())
    forms = {n: format_denomination(n, vocabulary) if _uniform_case(n) else format_pm(n)
             for n in names.unique()}
    df.loc[names.index, "name_harmonized"] = names.map(forms)
    print(f"   {sum(a != b for a, b in forms.items())} legal-entity names reformatted "
          f"out of {len(forms)}", flush=True)
    return df


def denomination_at_date(df: pd.DataFrame, hist: pd.DataFrame) -> pd.DataFrame:
    """Sirene name at the reference date of the family (first known name for earlier filings)"""
    df["denomination_at_date"] = np.nan
    if hist is None or hist.empty:
        return df
    targets = df.loc[(df["type"] == "pm") & df["siren"].notna(), ["siren", "earliest_filing_date"]]
    dates = reference_date(df)[targets.index]
    left = pd.DataFrame({"i": targets.index, "siren": targets["siren"].values, "date": dates.values})
    right = hist.loc[hist["start"].notna()].sort_values("start")
    found = pd.merge_asof(left.dropna(subset=["date"]).sort_values("date"), right, left_on="date",
                          right_on="start", by="siren", direction="backward").set_index("i")["denomination"]
    denom = found.reindex(targets.index).fillna(targets["siren"].map(hist.groupby("siren")["denomination"].first()))

    # formatting: harmonized name of the same siren if it matches, otherwise vocabulary of the harmonized names
    pm = df.loc[df["type"] == "pm"]
    existing = pm.dropna(subset=["siren", "name_harmonized"]).assign(
        key=lambda d: d["name_harmonized"].apply(normalize_pm)).groupby(["siren", "key"])["name_harmonized"].agg(
        lambda s: s.value_counts().index[0])
    vocabulary = _vocabulary(pd.concat([pm["name_source"], pm["name_corrected"]]).dropna())
    forms = {}
    for siren, name in set(zip(targets["siren"], denom)):
        if isinstance(name, str):
            forms[(siren, name)] = existing.get((siren, normalize_pm(name))) or format_denomination(
                name, vocabulary)
    df.loc[targets.index, "denomination_at_date"] = [forms.get((s_, n)) for s_, n in zip(targets["siren"], denom)]
    return df
