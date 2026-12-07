"""
Paysage dump: records, structures without legal personality, successions of records.
"""
import csv
import json
import os
import re
from collections import defaultdict

import numpy as np
import pandas as pd

from patstat.participants.names import DATA_DIR, normalize_pm

with open(os.path.join(DATA_DIR, "country_iso.csv"), encoding="utf-8") as _f:
    ISO3_TO_ISO2 = {r["iso3"]: r["iso2"] for r in csv.DictReader(l for l in _f if not l.startswith("#"))}


def load_paysage(path: str) -> pd.DataFrame:
    """
    names and active identifiers of the Paysage structures (API dump, one JSON structure per line);
    other_name: False for the main names (usual, official, English, displayed), True for the other names, the short
    name and the brand (often former names: "Areva NP" for Framatome); country: ISO alpha-2 code of the structure
    """
    rows = []
    with open(path, "r") as f:
        for line in f:
            struct = json.loads(line)
            ids = defaultdict(set)
            for ident in struct.get("identifiers") or []:
                if ident.get("active") is False:
                    continue
                ids[ident.get("type")].add(str(ident.get("value")).strip())
            sirens = {s[:9] for s in ids.get("siret", set())} | ids.get("siren", set())
            current_name = struct.get("currentName") or {}
            names = {current_name.get("usualName"), current_name.get("officialName"), current_name.get("nameEn"),
                     struct.get("displayName")}
            others = set(current_name.get("otherNames") or []) | {current_name.get("shortName"),
                                                                 current_name.get("brandName")}

            def unique(values, prefix=""):
                return prefix + next(iter(values)) if len(values) == 1 else np.nan

            common = {"id_paysage": struct.get("id"), "category": (struct.get("category") or {}).get("usualNameFr"),
                      "siren": unique(sirens), "ror": unique(ids.get("ror", set())),
                      "grid": unique(ids.get("grid", set())), "idref": unique(ids.get("idref", set()), "idref"),
                      "country": ISO3_TO_ISO2.get((struct.get("currentLocalisation") or {}).get("iso3"))}
            # main names first: drop_duplicates("id_paysage") keeps a main-name row
            for name, other in [(n, False) for n in names] + [(n, True) for n in others - names]:
                if isinstance(name, str) and name.strip():
                    rows.append({**common, "paysage_name": name, "key": normalize_pm(name), "other_name": other})
    columns = ["id_paysage", "paysage_name", "key", "category", "siren", "ror", "grid", "idref", "country",
               "other_name"]
    return pd.DataFrame(rows, columns=columns).drop_duplicates(["id_paysage", "paysage_name", "key", "other_name"])


# final parenthesis of the names imported from ROR: "Pfizer (United Kingdom)"; not "(DLR)" nor "(system)"
RE_FINAL_COUNTRY = re.compile(r"\s*\((?:[A-Z][a-z]+)(?: [A-Z][a-z]+)*\)\s*$")


# companies excluded from the renaming: their Paysage records (often imported from ROR) describe the group, whereas
# the applicants are precise legal entities ("F. Hoffmann-La Roche AG" would have become "Roche",
# "BASF Beauty Care Solutions France SAS" "BASF")
RE_COMPANY_CATEGORY = re.compile(r"(?i)entreprise|start-up|incubateur")


def foreign_usual_names(path: str) -> dict:
    """id_paysage -> usual (French) name of the structures located outside France, without the country
    parenthesis; universities, research organisations, foundations... (not the companies)"""
    names = {}
    with open(path, "r") as f:
        for line in f:
            struct = json.loads(line)
            iso3 = (struct.get("currentLocalisation") or {}).get("iso3")
            name = (struct.get("currentName") or {}).get("usualName")
            category = (struct.get("category") or {}).get("usualNameFr") or ""
            if RE_COMPANY_CATEGORY.search(category):
                continue
            if iso3 and iso3 != "FRA" and isinstance(name, str) and name.strip():
                names[struct.get("id")] = RE_FINAL_COUNTRY.sub("", name).strip() or name.strip()
    return names


def name_foreign_structures(df: pd.DataFrame, names: dict) -> pd.DataFrame:
    """
    legal entities attached to a foreign Paysage structure: a single harmonized name, the Paysage usual name
    ("Conseil national de la recherche" for all the spellings of the Consiglio Nazionale delle Ricerche)
    """
    if not names:
        return df
    targets = (df["type"] == "pm") & df["id_paysage"].isin(names.keys())
    new = df.loc[targets, "id_paysage"].map(names)
    changed = targets & (df["name_harmonized"] != df["id_paysage"].map(names))
    df.loc[targets, "name_harmonized"] = new
    print(f"   {int(changed.sum())} rows renamed after the Paysage usual name of "
          f"{df.loc[targets, 'id_paysage'].nunique()} foreign structures", flush=True)
    return df


def _date(value) -> pd.Timestamp:
    return pd.to_datetime(str(value)[:10], errors="coerce") if isinstance(value, str) and value else pd.NaT


WITHOUT_LEGAL_PERSONALITY = "3ectR3ectR3ectR"


def load_affiliations(path: str) -> pd.DataFrame:
    """
    Paysage structures without legal personality (current or past category) attached to an organisation by a
    structure-interne relation: id_paysage, parent_id, start (start of the affiliation);
    the most recent affiliation is kept when there are several
    """
    no_lp, links = set(), []
    with open(path, "r") as f:
        for line in f:
            struct = json.loads(line)
            ident = struct.get("id")
            if (struct.get("legalcategory") or {}).get("id") == WITHOUT_LEGAL_PERSONALITY:
                no_lp.add(ident)
            for rel in struct.get("relations") or []:
                if rel.get("resourceId") != ident:
                    continue
                if (rel.get("relationTag") == "structure-categorie-juridique" and
                        rel.get("relatedObjectId") == WITHOUT_LEGAL_PERSONALITY):
                    no_lp.add(ident)
                elif rel.get("relationTag") == "structure-interne":
                    links.append((rel.get("relatedObjectId"), ident, rel.get("startDate")))
    links = pd.DataFrame(links, columns=["id_paysage", "parent_id", "start"]).drop_duplicates()
    links = links.loc[links["id_paysage"].isin(no_lp) & (links["id_paysage"] != links["parent_id"])]
    links["start"] = pd.to_datetime(links["start"].astype(str).str[:10], errors="coerce")
    links = links.sort_values("start", na_position="first").drop_duplicates("id_paysage", keep="last")
    return links.reset_index(drop=True)


def _roots(affiliations: pd.DataFrame) -> dict:
    """structure without legal personality -> organisation holding the legal personality (chained affiliations)"""
    parent = affiliations.set_index("id_paysage")["parent_id"].to_dict()
    roots = {}
    for ident in parent:
        r, seen = ident, set()
        while r in parent and r not in seen:
            seen.add(r)
            r = parent[r]
        roots[ident] = r
    return roots


def attach(df: pd.DataFrame, affiliations: pd.DataFrame) -> pd.DataFrame:
    """id_paysage_parent: parent organisation at the reference date of the family"""
    df["id_paysage_parent"] = np.nan
    if affiliations is None or affiliations.empty:
        return df
    r = affiliations.set_index("id_paysage")
    rows = df.index[(df["type"] == "pm") & df["id_paysage"].isin(r.index)]
    start = df.loc[rows, "id_paysage"].map(r["start"])
    valid = start.isna() | (reference_date(df)[rows] >= start)
    df.loc[valid[valid].index, "id_paysage_parent"] = df.loc[valid[valid].index, "id_paysage"].map(
        r["parent_id"])
    return df


def load_successions(path: str) -> pd.DataFrame:
    """
    Paysage records with the same name linked by a succession relation (structure-predecesseur):
    one row per record with its group, its validity period and its identifiers;
    start = succession date when the record succeeds a record with the same name, otherwise creation date;
    end = succession date when it has a successor with the same name, otherwise closure date
    """
    records, relations = {}, set()
    with open(path, "r") as f:
        for line in f:
            struct = json.loads(line)
            # active identifiers preferably, otherwise inactive ones (a closed record often has its siret deactivated)
            ids = {}
            for active in (True, False):
                vals = defaultdict(set)
                for ident in struct.get("identifiers") or []:
                    if bool(ident.get("active", True)) == active:
                        vals[ident.get("type")].add(str(ident.get("value")))
                for col, types_ in [("siren", ("siret", "siren")), ("idref", ("idref",)), ("ror", ("ror",)),
                                    ("grid", ("grid",))]:
                    v = {x[:9] if col == "siren" else x for t in types_ for x in vals.get(t, set())}
                    if col not in ids and len(v) == 1:
                        ids[col] = ("idref" if col == "idref" else "") + v.pop()
            records[struct["id"]] = {"name": struct.get("displayName"), "creation": _date(struct.get("creationDate")),
                                     "closure": _date(struct.get("closureDate")),
                                     "category": (struct.get("category") or {}).get("usualNameFr"),
                                     "comue": ((struct.get("category") or {}).get("shortNameFr") == "COMUE"), **ids}
            for rel in struct.get("relations") or []:
                if rel.get("relationTag") == "structure-predecesseur":
                    relations.add((rel["relatedObjectId"], rel["resourceId"], rel.get("startDate")))
    parent = {}

    def find(i):
        parent.setdefault(i, i)
        while parent[i] != i:
            parent[i] = parent[parent[i]]
            i = parent[i]
        return i

    start, end = {}, {}
    for pred, succ, date in relations:
        if pred not in records or succ not in records:
            continue
        if normalize_pm(records[pred]["name"] or "") != normalize_pm(records[succ]["name"] or ""):
            continue
        parent[find(pred)] = find(succ)
        d = _date(date)
        if pd.notna(d):
            start[succ] = min(start.get(succ, d), d)
            end[pred] = min(end.get(pred, d), d - pd.Timedelta(days=1))
    rows = []
    for i in parent:
        f = records[i]
        rows.append({"id_paysage": i, "group": find(i), "start": start.get(i, f["creation"]),
                     "end": end.get(i, f["closure"]), "comue": f["comue"], "category_libelle": f["category"],
                     **{c: f.get(c, np.nan) for c in ["siren", "idref", "ror", "grid"]}})
    return pd.DataFrame(rows)


def reference_date(df: pd.DataFrame) -> pd.Series:
    """reference date shared by the whole family: earliest earliest_filing_date of the DOCDB family"""
    dates = pd.to_datetime(df["earliest_filing_date"].astype(str).str[:10], errors="coerce")
    return dates.groupby(df["docdb_family_id"]).transform("min")


def date_successions(df: pd.DataFrame, successions: pd.DataFrame) -> pd.DataFrame:
    """
    legal entities whose id_paysage belongs to a group of successive records with the same name:
    record valid at the reference date of the family (other than a COMUE if another record is valid; the oldest one if
    the date precedes all the records, the most recent one if it follows them); identifiers and category taken from
    the record
    """
    if "id_paysage_before_succession" not in df.columns:
        df["id_paysage_before_succession"] = np.nan
    if successions is None or successions.empty:
        return df
    records = successions.set_index("id_paysage")
    members = successions.groupby("group")
    concerned = (df["type"] == "pm") & df["id_paysage"].isin(records.index)
    dates = reference_date(df)[concerned]
    choice = {}
    for (grp, date), _ in pd.DataFrame({"group": df.loc[concerned, "id_paysage"].map(records["group"]),
                                        "date": dates}).groupby(["group", "date"], dropna=False):
        m = members.get_group(grp)
        if pd.isna(date):
            continue
        valid = m.loc[(m["start"].isna() | (m["start"] <= date)) & (m["end"].isna() | (m["end"] >= date))]
        if len(valid) > 1 and (~valid["comue"]).any():
            valid = valid.loc[~valid["comue"]]
        if valid.empty:
            later = m.loc[m["start"].notna() & (m["start"] > date)]
            valid = later.nsmallest(1, "start") if len(later) else m.loc[m["end"].notna()].nlargest(1, "end")
        if len(valid) == 1:
            choice[(grp, date)] = valid["id_paysage"].iloc[0]
    if not choice:
        return df
    keys = list(zip(df.loc[concerned, "id_paysage"].map(records["group"]), dates))
    new = pd.Series([choice.get(k, np.nan) for k in keys], index=df.loc[concerned].index)
    change = new.notna() & (new != df.loc[concerned, "id_paysage"])
    idx = change[change].index
    df.loc[idx, "id_paysage_before_succession"] = df.loc[idx, "id_paysage"]
    df.loc[idx, "id_paysage"] = new[idx]
    for col in ["siren", "idref", "ror", "grid", "category_libelle"]:
        df.loc[idx, col] = df.loc[idx, "id_paysage"].map(records[col]).values
    if "siret" in df.columns:
        # the siret of the former record is no longer valid
        old = df.loc[idx, "siret"].astype(str).str[:9] != df.loc[idx, "siren"].astype(str)
        df.loc[old[old].index, "siret"] = np.nan
    print(f"   Paysage successions: {len(idx)} rows change record "
          f"({df.loc[idx, 'id_paysage_before_succession'].nunique()} original records)", flush=True)
    return df
