"""
Propagation of values between participant rows.

- propagate: generic function used by the pipeline steps (p05, p06, p07b):
    mode "unique"      : a value is carried over only if it is the only one of the group among the donors;
    mode "majority" : the most frequent value of the group (empty values do not count);
    overwrite            : False (default) only fills empty cells, True also replaces existing values;
    block               : the columns are carried over together, from the same donor row;
- propagate_family, propagate_global: propagation of the harmonization identifiers (with conflicts).
"""

from collections import Counter

import numpy as np
import pandas as pd

from patstat.participants.columns import ATTR_COLS, ID_COLS
from patstat.participants.corrections import _manual
from patstat.participants.names import is_multiple, normalize_pm
from patstat.participants.paysage import _roots, date_successions


def _fill(df: pd.DataFrame, key: str, columns: list, origin: str, donors: pd.Series = None) -> tuple:
    """
    fills empty columns with the only value present for the same key among the donor rows;
    manually corrected values are the only donors for their key, and manually cleared cells
    are not filled;
    returns the df and the conflicts (several values for the same key)
    """
    if donors is None:
        donors = pd.Series(True, index=df.index)
    conflicts = []
    for col in columns:
        manual = _manual(df, col)
        ok = df[col].notna() & donors & ~df[col].apply(is_multiple) & df[key].notna() & (df[key] != "")
        manual_keys = df.loc[ok & manual, key].unique()
        ok &= manual | ~df[key].isin(manual_keys)
        values = df.loc[ok, [key, col]].drop_duplicates()
        nb = values.groupby(key)[col].nunique()
        uniques = values.loc[values[key].isin(nb[nb == 1].index)].set_index(key)[col]
        to_fill = df[col].isna() & ~manual & df[key].isin(uniques.index)
        df.loc[to_fill, col] = df.loc[to_fill, key].map(uniques)
        df.loc[to_fill, "ids_added"] += f"{col}:{origin}|"
        multiples = values.loc[values[key].isin(nb[nb > 1].index)].rename(columns={key: "key", col: "value"})
        if len(multiples) > 0:
            multiples["column"] = col
            multiples["origin"] = origin
            conflicts.append(multiples)
    conflicts = pd.concat(conflicts, ignore_index=True) if conflicts else pd.DataFrame(
        columns=["key", "value", "column", "origin"])
    return df, conflicts


# siren -> idref carry-over: distinctive word = at least DISTINCTIVE_WORD_LENGTH letters and present in at most
# DISTINCTIVE_WORD_THRESHOLD distinct legal-entity names ("national", "france", "industrie" are not enough)
DISTINCTIVE_WORD_LENGTH = 4
DISTINCTIVE_WORD_THRESHOLD = 50


def distinctive_words(keys: pd.Series) -> callable:
    """function key -> set of the distinctive words of this key, frequencies computed on the distinct keys"""
    freq = Counter(w for key in set(keys.dropna()) for w in set(key.split()))

    def words(key: str) -> set:
        return {w for w in str(key).split()
                if len(w) >= DISTINCTIVE_WORD_LENGTH and freq[w] <= DISTINCTIVE_WORD_THRESHOLD}
    return words


def compatible_names(key: str, donor_keys: set, words) -> bool:
    """same normalized name as a donor, or at least one distinctive word in common with one of them"""
    if key in donor_keys:
        return True
    w = words(key)
    return bool(w) and any(w & words(k) for k in donor_keys)


def _idref_by_siren(dpm: pd.DataFrame, donors: pd.Series) -> tuple:
    """
    siren -> idref, with two safeguards (a single wrong siren used to copy the idref of another organisation onto
    all the rows of the siren, e.g. the idref of BASF on 12,791 rows of Saint-Gobain Glass France):
    A. only rows whose idref is original are donors (not an idref added by p08c: family, name);
    B. the name of the receiver must be that of a donor of this idref for this siren, or share a distinctive
       word with it;
    refused idref are recorded in ids_refused (idref:siren_chain=... for A, idref:siren_name=... for B);
    returns the df and the conflicts (several original idref for the same siren)
    """
    col, key = "idref", "siren"
    manual = _manual(dpm, col)
    base = (dpm[col].notna() & donors & ~dpm[col].apply(is_multiple) & dpm[key].notna() & (dpm[key] != ""))
    manual_keys = dpm.loc[base & manual, key].unique()
    base &= manual | ~dpm[key].isin(manual_keys)
    original = base & (manual | ~dpm["ids_added"].str.contains(f"{col}:", regex=False))

    def uniques(ok):
        values = dpm.loc[ok, [key, col]].drop_duplicates()
        nb = values.groupby(key)[col].nunique()
        return values.loc[values[key].isin(nb[nb == 1].index)].set_index(key)[col], values, nb

    original_values, values, nb = uniques(original)
    all_values, _, _ = uniques(base)
    receivers = dpm[col].isna() & ~manual
    # A: idref unique on the siren but carried only by rows filled by p08c
    chain = receivers & dpm[key].isin(all_values.index) & ~dpm[key].isin(original_values.index) & \
        ~dpm[key].isin(nb[nb > 1].index)
    dpm.loc[chain, "ids_refused"] += f"{col}:siren_chain=" + dpm.loc[chain, key].map(all_values) + "|"
    # B: names of the original donors per siren
    words = distinctive_words(dpm["global_key"])
    donor_names = dpm.loc[original & dpm[key].isin(original_values.index)].groupby(key)["global_key"].agg(set)
    cand = receivers & dpm[key].isin(original_values.index)
    ok = pd.Series([compatible_names(c, donor_names[s], words) for c, s in
                    zip(dpm.loc[cand, "global_key"], dpm.loc[cand, key])], index=dpm.index[cand], dtype=bool)
    to_fill, refused = ok.index[ok], ok.index[~ok]
    dpm.loc[to_fill, col] = dpm.loc[to_fill, key].map(original_values)
    dpm.loc[to_fill, "ids_added"] += f"{col}:siren|"
    dpm.loc[refused, "ids_refused"] += f"{col}:siren_name=" + dpm.loc[refused, key].map(original_values) + "|"
    print(f"   siren -> idref: {len(to_fill)} rows filled; refused: {int(chain.sum())} idref added by "
          f"p08c (not original), {len(refused)} names without a distinctive word in common with the donors",
          flush=True)
    multiples = values.loc[values[key].isin(nb[nb > 1].index)].rename(columns={key: "key", col: "value"})
    multiples["column"], multiples["origin"] = col, "siren"
    return dpm, multiples


def propagate_family(df: pd.DataFrame) -> tuple:
    """identifiers and attributes shared within the cluster"""
    for col in ["ids_added", "ids_refused"]:
        if col not in df.columns:
            df[col] = ""
    return _fill(df, "cluster_id", ID_COLS + ATTR_COLS, "family", donors=df["consistent"])


# identifiers for which a cell emptied by a manual correction means "the participant has none"
MANUAL_EMPTY_COLS = ID_COLS


def apply_manual_empty(df: pd.DataFrame, columns: list = None) -> tuple:
    """
    a cell emptied by a manual correction means that the participant has no such identifier: the value is removed
    from the other rows of its cluster (added by p08c or original), unless a row of the cluster carries a manually
    corrected value for this column (contradictory corrections: nothing is changed);
    each removal is recorded in ids_refused (idref:manual_empty=<value>|) and returned for checking
    (key_appln_nr_person, cluster_id, column, value, origin = p08c / original); a removed siren also removes the
    siret of the row that starts with it
    """
    columns = [c for c in (MANUAL_EMPTY_COLS if columns is None else columns) if c in df.columns]
    removed = []
    for col in columns:
        manual = _manual(df, col)
        emptied = set(df.loc[manual & df[col].isna(), "cluster_id"])
        corrected = set(df.loc[manual & df[col].notna(), "cluster_id"])
        target = df["cluster_id"].isin(emptied - corrected) & df[col].notna() & ~manual
        if not target.any():
            continue
        rows = df.loc[target, ["key_appln_nr_person", "cluster_id", col]].rename(columns={col: "value"})
        rows.insert(2, "column", col)
        rows["origin"] = np.where(df.loc[target, "ids_added"].str.contains(f"{col}:", regex=False), "p08c",
                                  "original")
        removed.append(rows)
        if col == "siren" and "siret" in df.columns:
            siret = target & (df["siret"].fillna("").str[:9] == df["siren"].fillna("#"))
            if siret.any():
                extra = df.loc[siret, ["key_appln_nr_person", "cluster_id", "siret"]].rename(columns={"siret": "value"})
                extra.insert(2, "column", "siret")
                extra["origin"] = rows.loc[siret[siret].index, "origin"].values
                removed.append(extra)
                df.loc[siret, "siret"] = np.nan
        df.loc[target, "ids_refused"] += col + ":manual_empty=" + df.loc[target, col] + "|"
        df.loc[target, "ids_added"] = df.loc[target, "ids_added"].str.replace(rf"{col}:[^|]*\|", "", regex=True)
        df.loc[target, col] = np.nan
    removed = pd.concat(removed, ignore_index=True) if removed else pd.DataFrame(
        columns=["key_appln_nr_person", "cluster_id", "column", "value", "origin"])
    return df, removed


# minimum length (normalized name) of a Paysage other name used to assign an id_paysage
OTHER_NAME_LENGTH = 6


def propagate_global(df: pd.DataFrame, paysage: pd.DataFrame = None, successions: pd.DataFrame = None,
                    affiliations: pd.DataFrame = None) -> tuple:
    """
    legal entities only (homonyms make the approach too risky for natural persons):
    - normalized harmonized name -> identifiers, when this name is associated with a single value in the whole base;
    - siren -> id_paysage, ror, grid; siren -> idref with the safeguards of _idref_by_siren;
    - Paysage dump: siren -> id_paysage, then exact normalized name -> id_paysage and its identifiers (main names;
      other names only in the country of the structure).
    """
    pm = df["type"] == "pm"
    dpm = df.loc[pm].copy()
    # successive records with the same name: a single value per group during propagation (otherwise "Université
    # Grenoble Alpes" would carry three id_paysage and would not be propagated), then dated record for filled rows
    originals = {}
    if successions is not None and not successions.empty:
        records = successions.set_index("id_paysage")
        for col in ID_COLS:
            # value of a record of the group -> value of the record representing the group
            to_group = successions.dropna(subset=[col]).set_index(col)["group"]
            to_group = to_group[~to_group.index.duplicated(keep=False)]
            target = to_group if col == "id_paysage" else to_group.map(records[col]).dropna()
            originals[col] = dpm[col].copy()
            to_replace = dpm[col].isin(target.index)
            dpm.loc[to_replace, col] = dpm.loc[to_replace, col].map(target)
    dpm["global_key"] = dpm["name_harmonized"].apply(normalize_pm)
    # same name in the same country: short or generic names ("safe", "etf") refer to different entities
    dpm["name_country_key"] = dpm["global_key"] + "|" + dpm["country_corrected"].fillna("")
    dpm.loc[dpm["global_key"].str.len() <= 3, "name_country_key"] = ""
    donors = dpm["consistent"] & ~dpm["name_to_check"]
    dpm, name_conflicts = _fill(dpm, "name_country_key", ID_COLS, "name", donors=donors)
    dpm, siren_conflicts = _fill(dpm, "siren", ["id_paysage", "ror", "grid"], "siren", donors=donors)
    if "ids_refused" not in dpm.columns:
        dpm["ids_refused"] = ""
    dpm, idref_conflicts = _idref_by_siren(dpm, donors)
    siren_conflicts = pd.concat([siren_conflicts, idref_conflicts], ignore_index=True)
    if affiliations is not None and not affiliations.empty and len(siren_conflicts) > 0:
        # siren shared by an organisation and its internal structures without legal personality: not a conflict
        roots = _roots(affiliations)
        ids = dpm.loc[dpm["siren"].isin(siren_conflicts["key"]) & dpm["id_paysage"].notna(),
                      ["siren", "id_paysage"]].drop_duplicates()
        ids["root"] = ids["id_paysage"].map(lambda x: roots.get(x, x))
        nb = ids.groupby("siren").agg(roots=("root", "nunique"), records=("id_paysage", "nunique"))
        shared = nb.index[(nb["roots"] == 1) & (nb["records"] > 1)]
        if len(shared) > 0:
            print(f"   {len(shared)} siren shared by an organisation and its structures without legal personality "
                  f"(not reported as conflicts): {', '.join(shared[:10])}", flush=True)
            siren_conflicts = siren_conflicts.loc[~siren_conflicts["key"].isin(shared)]

    if paysage is not None:
        by_siren = paysage.loc[paysage["siren"].notna(), ["siren", "id_paysage"]].drop_duplicates()
        by_siren = by_siren.loc[~by_siren["siren"].duplicated(keep=False)].set_index("siren")["id_paysage"]
        to_fill = dpm["id_paysage"].isna() & ~_manual(dpm, "id_paysage") & dpm["siren"].isin(by_siren.index)
        dpm.loc[to_fill, "id_paysage"] = dpm.loc[to_fill, "siren"].map(by_siren)
        dpm.loc[to_fill, "ids_added"] += "id_paysage:paysage_siren|"

        main = paysage.loc[~paysage["other_name"]] if "other_name" in paysage.columns else paysage
        by_name = main.loc[main["key"].str.len() > 3, ["key", "id_paysage"]].drop_duplicates()
        by_name = by_name.loc[~by_name["key"].duplicated(keep=False)].set_index("key")["id_paysage"]
        to_fill = (dpm["id_paysage"].isna() & ~_manual(dpm, "id_paysage") & dpm["siren"].isna() &
                   dpm["global_key"].isin(by_name.index))
        dpm.loc[to_fill, "id_paysage"] = dpm.loc[to_fill, "global_key"].map(by_name)
        dpm.loc[to_fill, "ids_added"] += "id_paysage:paysage_nom|"

        # Paysage other names (former names, short name, brand): only in the country of the structure ("Pfizer" is
        # another name of "Pfizer (United Kingdom)"), names of at least OTHER_NAME_LENGTH characters, absent from the
        # main names and specific to a single structure
        if "other_name" in paysage.columns:
            others = paysage.loc[paysage["other_name"] & (paysage["key"].str.len() >= OTHER_NAME_LENGTH) &
                                 ~paysage["key"].isin(main["key"]) & paysage["country"].notna(),
                                 ["key", "id_paysage", "country"]].drop_duplicates()
            others = others.loc[~others["key"].duplicated(keep=False)].set_index("key")
            to_fill = (dpm["id_paysage"].isna() & ~_manual(dpm, "id_paysage") & dpm["siren"].isna() &
                       dpm["global_key"].isin(others.index))
            to_fill &= dpm["global_key"].map(others["country"]) == dpm["country_corrected"]
            dpm.loc[to_fill, "id_paysage"] = dpm.loc[to_fill, "global_key"].map(others["id_paysage"])
            dpm.loc[to_fill, "ids_added"] += "id_paysage:paysage_other_name|"

        # identifiers of the Paysage structure for the rows that have just received one
        records = paysage.drop_duplicates("id_paysage").set_index("id_paysage")
        received = dpm["ids_added"].str.contains("id_paysage:paysage", regex=False)
        for col in ["siren", "ror", "grid", "idref"]:
            to_fill = received & dpm[col].isna() & ~_manual(dpm, col)
            vals = dpm.loc[to_fill, "id_paysage"].map(records[col]).dropna()
            dpm.loc[vals.index, col] = vals
            dpm.loc[vals.index, "ids_added"] += f"{col}:paysage|"

    if originals:
        for col, before in originals.items():
            # rows that already had a value: it is restored; filled rows: value of the group, dated below
            dpm.loc[before.notna(), col] = before[before.notna()]
        dpm = date_successions(dpm, successions)
        df["id_paysage_before_succession"] = df.get("id_paysage_before_succession", np.nan)
        df.loc[pm, ["id_paysage_before_succession", "category_libelle"]] = dpm[
            ["id_paysage_before_succession", "category_libelle"]].values
        if "siret" in df.columns:
            df.loc[pm, "siret"] = dpm["siret"].values
    if "ids_refused" not in df.columns:
        df["ids_refused"] = ""
    df.loc[pm, ID_COLS + ["ids_added", "ids_refused"]] = dpm[ID_COLS + ["ids_added", "ids_refused"]].values
    return df, pd.concat([name_conflicts, siren_conflicts], ignore_index=True)



def _empty(series: pd.Series) -> pd.Series:
    return series.isna() | (series.astype(str) == "")


def propagate(df: pd.DataFrame, key: list, columns: list, mode: str = "unique", donors: pd.Series = None,
             receivers: pd.Series = None, overwrite: bool = False, block: bool = False,
             unique_key: list = None) -> pd.DataFrame:
    """
    carries over the values of columns between rows that share the same key;
    donors / receivers: masks of the rows that may give / receive (all by default);
    overwrite: also replace existing values; block: carry the columns over together, from the same donor row;
    unique_key: group on which uniqueness is checked (key by default); must contain the columns
    of key used for uniqueness, the value being carried over on key (e.g. corrected name unique per family and
    applicant number, carried over per family, number and source name);
    empty values ('' or NaN) are never given; returns a copy of df
    """
    key = list(key)
    unique_key = list(unique_key) if unique_key else key
    donors = pd.Series(True, index=df.index) if donors is None else donors.reindex(df.index, fill_value=False)
    receivers = pd.Series(True, index=df.index) if receivers is None else receivers.reindex(df.index,
                                                                                         fill_value=False)
    df = df.copy()
    keys_ok = df[list(dict.fromkeys(key + unique_key))].notna().all(axis=1)
    groups = [columns] if block else [[c] for c in columns]
    for cols in groups:
        gifts = df.loc[donors & keys_ok & ~_empty(df[cols[0]]), list(dict.fromkeys(key + unique_key)) + cols]
        if gifts.empty:
            continue
        if mode == "unique":
            distinct = gifts.drop_duplicates(unique_key + cols)
            uniques = distinct.groupby(unique_key)[cols[0]].transform("size") == 1
            values = gifts.loc[gifts.set_index(unique_key).index.isin(
                distinct.loc[uniques].set_index(unique_key).index)].drop_duplicates(key + cols)
            # a given key must receive only one value
            values = values.loc[~values.duplicated(key, keep=False)]
        elif mode == "majority":
            counts = gifts.groupby(key + cols, sort=False).size().reset_index(name="n")
            # on a tie, the first value encountered (row order)
            values = counts.sort_values("n", ascending=False, kind="stable").drop_duplicates(key)
        else:
            raise ValueError(f"unknown mode: {mode}")
        values = values[key + cols].rename(columns={c: f"__{c}" for c in cols})
        targets = df.loc[receivers & keys_ok, key].reset_index().merge(values, on=key, how="inner").set_index("index")
        if targets.empty:
            continue
        to_fill = targets.index if overwrite else targets.index[_empty(df.loc[targets.index, cols[0]]).values]
        for c in cols:
            df.loc[to_fill, c] = targets.loc[to_fill, f"__{c}"].values
    return df
