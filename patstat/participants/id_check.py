"""
Check of the original identifiers of legal entities, before the propagation of p08c.

A siren or an id_paysage is refused when the applicant's name has nothing in common with the reference names of the
identifier: Paysage names of the structure (usual, official, English name, acronyms including the local acronym,
short name, brand, other names) and successive Sirene names (for an id_paysage: those of the siren of the
structure). Examples found in spring 2026: Bostik with the id_paysage of the CNRS, Schneider Electric with that of
Grenoble INP, General Electric with the siren of Snecma; the propagation (cluster, siren -> id_paysage) then copied
these errors onto thousands of rows.

Compatible names (after normalize_pm): identical (also without spaces), words of one included in those of the other
(at least two words, or a one-word acronym), a common distinctive word (at least WORD_LENGTH letters and present in
at most WORD_THRESHOLD distinct names: "gobain" or "safran" count, "universite" or "france" do not), a distinctive
word glued in the other name ("airbusgroup"), or close distinctive parts ("turbomeka" / "turbomeca").
Manually corrected values and identifiers without a reference name are never refused.
Refusals are recorded in ids_refused: siren:name=..., id_paysage:name=...
"""
import json
from collections import Counter, defaultdict
from difflib import SequenceMatcher

import pandas as pd

from patstat.participants.corrections import _manual
from patstat.participants.names import is_multiple, normalize_pm

WORD_LENGTH = 4
WORD_THRESHOLD = 300
GLUED_LENGTH = 5
CLOSE_RATIO = 0.85


def load_paysage_names(path: str) -> tuple:
    """Paysage dump -> (id_paysage -> normalized names, id_paysage -> siren when the structure has a single one)"""
    names, sirens = defaultdict(set), {}
    with open(path, "r") as f:
        for line in f:
            struct = json.loads(line)
            current = struct.get("currentName") or {}
            candidates = [current.get(k) for k in ("usualName", "officialName", "nameEn", "acronymFr", "acronymEn",
                                                   "acronymLocal", "shortName", "brandName")]
            candidates += list(current.get("otherNames") or []) + [struct.get("displayName")]
            for name in candidates:
                if isinstance(name, str) and name.strip():
                    key = normalize_pm(name)
                    if key:
                        names[struct.get("id")].add(key)
            s = {str(i.get("value")).strip()[:9] for i in struct.get("identifiers") or []
                 if i.get("type") in ("siren", "siret") and i.get("active") is not False}
            if len(s) == 1:
                sirens[struct.get("id")] = s.pop()
    return dict(names), sirens


def references(paysage_names: dict, paysage_sirens: dict, denominations: pd.DataFrame) -> tuple:
    """reference names: (id_paysage -> names, siren -> names); denominations: columns siren, denomination"""
    by_siren = defaultdict(set)
    if denominations is not None and not denominations.empty:
        for s, d in zip(denominations["siren"], denominations["denomination"]):
            key = normalize_pm(d)
            if key:
                by_siren[s].add(key)
    paysage_refs = {i: set(n) | by_siren.get(paysage_sirens.get(i), set()) for i, n in paysage_names.items()}
    siren_refs = defaultdict(set, {s: set(n) for s, n in by_siren.items()})
    for i, s in paysage_sirens.items():
        siren_refs[s] |= paysage_names.get(i, set())
    return paysage_refs, dict(siren_refs)


def compatible(key: str, refs: set, freq: Counter):
    """True / False; None if the identifier has no reference name (no judgement possible)"""
    if not refs:
        return None
    if not key:
        return True

    def distinctive(k):
        return [t for t in k.split() if len(t) >= WORD_LENGTH and freq[t] <= WORD_THRESHOLD]

    words, glued, dist = set(key.split()), key.replace(" ", ""), distinctive(key)
    for r in refs:
        words_r, glued_r = set(r.split()), r.replace(" ", "")
        if glued == glued_r:
            return True
        small, large = (words, words_r) if len(words) <= len(words_r) else (words_r, words)
        if small <= large and (len(small) >= 2 or len(next(iter(small))) >= 3):
            return True
        dist_r = distinctive(r)
        if set(dist) & set(dist_r):
            return True
        if any(len(t) >= GLUED_LENGTH and t in glued for t in dist_r) or \
                any(len(t) >= GLUED_LENGTH and t in glued_r for t in dist):
            return True
        a, b = "".join(dist), "".join(dist_r)
        if len(a) >= GLUED_LENGTH and len(b) >= GLUED_LENGTH and SequenceMatcher(None, a, b).ratio() >= CLOSE_RATIO:
            return True
    return False


def check_identifiers(df: pd.DataFrame, paysage_refs: dict, siren_refs: dict) -> pd.DataFrame:
    """removes (and records in ids_refused) the original siren and id_paysage incompatible with the applicant's
    name; the corrected name and the harmonized name are both tried"""
    for col in ["ids_added", "ids_refused"]:
        if col not in df.columns:
            df[col] = ""
    pm = df["type"] == "pm"
    keys = pd.DataFrame({"corrected": df.loc[pm, "name_corrected"].fillna("").map(normalize_pm)}, index=df.index[pm])
    keys["harmonized"] = (df.loc[pm, "name_harmonized"].fillna("").map(normalize_pm)
                          if "name_harmonized" in df.columns else keys["corrected"])
    freq = Counter(w for k in set(keys["corrected"]) | set(keys["harmonized"]) for w in set(k.split()))
    for col, refs in [("siren", siren_refs), ("id_paysage", paysage_refs)]:
        if col not in df.columns:
            continue
        to_check = (pm & df[col].notna() & (df[col].astype(str) != "") & ~_manual(df, col) &
                    ~df[col].apply(is_multiple))
        pairs = pd.DataFrame({"value": df.loc[to_check, col],
                              "corrected": keys.loc[to_check[to_check].index, "corrected"],
                              "harmonized": keys.loc[to_check[to_check].index, "harmonized"]})
        uniques = pairs.drop_duplicates()
        ok = [compatible(c, refs.get(v), freq) is not False or compatible(h, refs.get(v), freq) is not False
              for v, c, h in zip(uniques["value"], uniques["corrected"], uniques["harmonized"])]
        refused = uniques.loc[[not x for x in ok]]
        idx = pairs.reset_index().merge(refused, on=["value", "corrected", "harmonized"])["index"]
        df.loc[idx, "ids_refused"] += f"{col}:name=" + df.loc[idx, col].astype(str) + "|"
        if col == "siren" and "siret" in df.columns:
            siret = df.loc[idx, "siret"].astype(str)
            same = idx[siret.str[:9].values == df.loc[idx, "siren"].astype(str).values]
            df.loc[same, "siret"] = None
        df.loc[idx, col] = None
        print(f"   {col} check: {len(idx)} rows refused ({refused['value'].nunique()} identifiers) "
              f"out of {int(to_check.sum())} legal-entity rows", flush=True)
    return df
