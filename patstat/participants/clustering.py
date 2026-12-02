"""
Grouping of the variants of a same participant within a DOCDB family (cluster_id).
"""
import time
from collections import defaultdict

import numpy as np
import pandas as pd
from rapidfuzz import fuzz

from patstat.participants.columns import ATTR_COLS, ID_COLS
from patstat.participants.corrections import _manual
from patstat.participants.names import CYRILLIC_AUTHS, TRANSLIT_AUTHS, _base, is_multiple, is_non_latin, normalize_pm, normalize_pp
from patstat.participants.similarity import (PHONETIC_GAP, TRANSLIT_GAP, CONSISTENCY_THRESHOLD, PHONETIC_THRESHOLD,
                                             THRESHOLD_PM, THRESHOLD_PP, TRANSLIT_THRESHOLD, compatible_initials, phonetic_score,
                                             score_pp)


BLOCKING_IDS = {"pm": ["siren", "id_paysage"], "pp": ["idref"]}
SIREN_SEP = "\x1f"  # separator between name and manual siren in the unit key (pm)


def prepare(part: pd.DataFrame) -> pd.DataFrame:
    df = part.copy()
    if "manual_correction" not in df.columns:
        df["manual_correction"] = ""
        df["manual_group"] = -1
    for col in ID_COLS + ATTR_COLS:
        if col not in df.columns:
            df[col] = np.nan
        df[col] = df[col].replace("", np.nan)
    df["person_id"] = df["person_id"].astype(str).replace({"<NA>": "", "nan": "", "None": ""})

    parts = df["key_appln_nr_person"].str.rsplit("_", n=3, expand=True)
    df["role_applt"] = parts[2].fillna("0") != "0"
    df["role_invt"] = parts[3].fillna("0") != "0"
    df["translit"] = df["appln_auth"].isin(TRANSLIT_AUTHS)
    df["cyrillic"] = df["appln_auth"].isin(CYRILLIC_AUTHS)
    df["multiple"] = df["name_corrected"].apply(is_multiple)

    is_pp = df["type"] == "pp"
    unusable_source = df["name_source"].apply(is_non_latin) | df["name_source"].isna()
    df["key_name"] = ""
    df.loc[is_pp & ~unusable_source, "key_name"] = df.loc[is_pp & ~unusable_source, "name_source"].apply(
        normalize_pp)
    df.loc[is_pp & unusable_source, "key_name"] = df.loc[is_pp & unusable_source, "name_corrected"].apply(
        normalize_pp)
    df.loc[~is_pp, "key_name"] = df.loc[~is_pp, "name_corrected"].apply(normalize_pm)
    # name empty after normalization: keep the base string so that nothing is lost
    empty = df["key_name"] == ""
    df.loc[empty, "key_name"] = df.loc[empty, "name_corrected"].apply(_base)
    # pm: the same name in two countries means two companies (Cummins Filtration SARL / IP Inc.)
    df["country"] = df["country_corrected"].fillna("") if "country_corrected" in df.columns else ""
    df["unit"] = df["key_name"]
    df.loc[~is_pp, "unit"] = df.loc[~is_pp, "key_name"] + "|" + df.loc[~is_pp, "country"]
    # pm: same name, different siren given by manual corrections (Airbus Operations SAS / Ltd
    # co-applicants): two participants; the siren is removed from the compared names (_Clusters)
    # only if the name carries several siren on the same application (co-applicants), at least one of them manual;
    # successive siren on different applications (S.P.C.M. then SNF) remain the same participant
    with_siren = ~is_pp & df["siren"].notna() & (df["siren"] != "")
    fam_key = df["docdb_family_id"].astype(str) + "|" + df["unit"]
    per_appln = df.loc[with_siren].groupby([fam_key[with_siren], df.loc[with_siren, "key_appln_nr"]])["siren"].nunique()
    several = (per_appln > 1).groupby(level=0).any()
    manual = df.loc[with_siren & _manual(df, "siren")].groupby(fam_key[with_siren & _manual(df, "siren")])["siren"].nunique()
    to_split = several.index[several].intersection(manual.index[manual > 0])
    # or several siren given by manual corrections (STMicroelectronics SA / S.r.l.: same normalized name)
    to_split = to_split.union(manual.index[manual > 1])
    manual_siren = with_siren & fam_key.isin(to_split)
    df.loc[manual_siren, "unit"] = (df.loc[manual_siren, "key_name"] + SIREN_SEP + df.loc[manual_siren, "siren"] +
                                     "|" + df.loc[manual_siren, "country"])

    # second strong link: source name (pm), corrected name (pp)
    df["link_name"] = ""
    df.loc[~is_pp, "link_name"] = df.loc[~is_pp, "name_source"].apply(normalize_pm)
    df.loc[is_pp, "link_name"] = df.loc[is_pp, "name_corrected"].apply(normalize_pp)

    # natural persons: the corrected name (and so the identifiers derived from it) must match
    # the source name, otherwise the row is used neither as evidence nor as an identifier donor
    df["consistent"] = ~df["multiple"]
    df.loc[is_pp, "consistent"] = [score_pp(c, k) >= CONSISTENCY_THRESHOLD or (bool(c) and set(c.split()) == set(k.split()))
                                  for c, k in zip(df.loc[is_pp, "link_name"], df.loc[is_pp, "key_name"])]
    # CN applications: transcribed source name (pinyin of an often French name), with no resemblance to the real name
    df.loc[_consistent_cn(df, is_pp, parts[3]), "consistent"] = True
    # manual corrections: checked, they are used as evidence and as donors
    df.loc[df["manual_correction"] != "", "consistent"] = True
    df["manual_name"] = ""
    manual_name = _manual(df, "name_corrected") & df["name_corrected"].notna()
    df.loc[manual_name & is_pp, "manual_name"] = df.loc[manual_name & is_pp, "name_corrected"].apply(normalize_pp)
    df.loc[manual_name & ~is_pp, "manual_name"] = df.loc[manual_name & ~is_pp, "name_corrected"].apply(normalize_pm)
    empty = manual_name & (df["manual_name"] == "")
    df.loc[empty, "manual_name"] = df.loc[empty, "name_corrected"].apply(_base)
    df.loc[is_pp & ~df["consistent"], "link_name"] = ""
    return df


def _consistent_cn(df: pd.DataFrame, is_pp: pd.Series, invt_seq) -> pd.Series:
    """
    natural persons of CN applications judged inconsistent (corrected name with no resemblance to the source name)
    whose corrected name is the source name of the inventor of the same rank in an application of another office of
    the family, both applications having the same number of inventors: the CN source name is a transcription
    (pinyin of an often French name) and the corrected name taken by rank is right;
    manual check of 100 cases (November 2026): 97 out of 99 same person
    """
    rank = pd.to_numeric(invt_seq, errors="coerce").fillna(0).astype(int)
    inventor = is_pp & (rank > 0)
    cand = inventor & ~df["consistent"] & ~df["multiple"] & (df["appln_auth"] == "CN") & (df["link_name"] != "")
    res = pd.Series(False, index=df.index)
    if not cand.any():
        return res
    families = set(df.loc[cand, "docdb_family_id"])
    inv = df.loc[inventor & df["docdb_family_id"].isin(families), ["docdb_family_id", "key_appln_nr", "appln_auth",
                                                                   "name_source"]].assign(rank=rank)
    nb_inv = inv.groupby("key_appln_nr")["rank"].nunique()
    others = inv.loc[inv["appln_auth"] != "CN"]
    sources = defaultdict(list)
    for fam, r, appln, src in zip(others["docdb_family_id"], others["rank"], others["key_appln_nr"],
                                  others["name_source"].apply(normalize_pp)):
        if src:
            sources[(fam, r)].append((nb_inv[appln], src))
    ok = [any(n == nb_inv[appln] and score_pp(c, s) >= CONSISTENCY_THRESHOLD for n, s in sources.get((fam, r), []))
          for fam, r, appln, c in zip(df.loc[cand, "docdb_family_id"], rank[cand], df.loc[cand, "key_appln_nr"],
                                      df.loc[cand, "link_name"])]
    res[cand] = ok
    print(f"   CN applications: {int(res.sum())} corrected names taken by rank judged consistent", flush=True)
    return res


class _Clusters:
    """union-find on the distinct names of a family, with the incompatibility constraints"""

    def __init__(self, rows: pd.DataFrame, typ: str):
        self.typ = typ
        keys, self.idx = np.unique(rows["unit"].values, return_inverse=True)
        # compared names: the key without the country
        self.units = np.array([c.rsplit("|", 1)[0].split(SIREN_SEP)[0] if typ == "pm" else c for c in keys],
                              dtype=object)
        n = len(self.units)
        self.countries = [{c.rsplit("|", 1)[1]} - {""} if typ == "pm" else set() for c in keys]
        self.parent = list(range(n))
        self.places = [set() for _ in range(n)]  # (application, role, person_id)
        self.ids = [defaultdict(set) for _ in range(n)]
        self.latin = [False] * n
        # names seen only in Cyrillic offices (Russian spelling of Latin names)
        self.cyrillic = [True] * n
        # original names (name_source): the phonetic key compares them too, as the manually corrected name may be
        # that of a successor (TURBOMECA corrected to Safran Helicopter Engines, TURBOMEKA in RU)
        self.sources = [set() for _ in range(n)]
        sources = rows["name_source"].values if "name_source" in rows else [None] * len(rows)
        self.names = [[u] for u in self.units]
        self.methods = [set() for _ in range(n)]
        self.manual = [set() for _ in range(n)]  # manually corrected names
        columns = zip(self.idx, rows["key_appln_nr"].values, rows["person_id"].values,
                      rows["role_applt"].values, rows["role_invt"].values, rows["translit"].values,
                      rows["consistent"].values, rows["manual_name"].values,
                      rows["cyrillic"].values if "cyrillic" in rows else
                      rows["appln_auth"].isin(CYRILLIC_AUTHS).values)
        for i, (u, appln, pid, ra, ri, tr, ok, nm, cy) in enumerate(columns):
            if isinstance(sources[i], str):
                self.sources[u].add(sources[i])
            if nm:
                self.manual[u].add(nm)
            if ra:
                self.places[u].add((appln, "a", pid))
            if ri:
                self.places[u].add((appln, "i", pid))
            if not tr:
                self.latin[u] = True
            if not cy:
                self.cyrillic[u] = False
            if ok:
                for col in BLOCKING_IDS[typ]:
                    v = rows[col].values[i]
                    if isinstance(v, str) and not is_multiple(v):
                        self.ids[u][col].add(v)

    def find(self, i):
        while self.parent[i] != i:
            self.parent[i] = self.parent[self.parent[i]]
            i = self.parent[i]
        return i

    def compatible(self, c1, c2, force=False):
        if c1 == c2:
            return False
        if self.manual[c1] and self.manual[c2] and not (self.manual[c1] & self.manual[c2]):
            return False
        if force:
            return True
        taken = {(a, r) for a, r, _ in self.places[c1]}
        for a, r, pid in self.places[c2]:
            if (a, r) in taken and (a, r, pid) not in self.places[c1]:
                return False
        for col in BLOCKING_IDS[self.typ]:
            if self.ids[c1][col] and self.ids[c2][col] and not (self.ids[c1][col] & self.ids[c2][col]):
                return False
        if self.countries[c1] and self.countries[c2] and not (self.countries[c1] & self.countries[c2]):
            return False
        return True

    def merge(self, i, j, method, force=False):
        """
        merges the clusters of i and j if they are compatible; returns True if merged
        force: only the incompatibility of manually corrected names is checked
        """
        c1, c2 = self.find(i), self.find(j)
        if not self.compatible(c1, c2, force):
            return False
        c, other = min(c1, c2), max(c1, c2)
        self.parent[other] = c
        self.places[c] |= self.places[other]
        for col in BLOCKING_IDS[self.typ]:
            self.ids[c][col] |= self.ids[other][col]
        self.latin[c] = self.latin[c] or self.latin[other]
        self.cyrillic[c] = self.cyrillic[c] and self.cyrillic[other]
        self.countries[c] |= self.countries[other]
        self.names[c] += self.names[other]
        self.sources[c] |= self.sources[other]
        self.manual[c] |= self.manual[other]
        self.methods[c] |= self.methods[other] | {method}
        return True

    def roots(self):
        return sorted({self.find(i) for i in range(len(self.units))})


def _family_clusters(rows: pd.DataFrame, typ: str) -> tuple:
    """for each row of the group (one family, one type): local cluster number and merge methods"""
    cl = _Clusters(rows, typ)
    n = len(cl.units)

    # manual corrections: the keys of the same correction row refer to the same participant
    first = {}
    for u, g in zip(cl.idx, rows["manual_group"].values):
        if g < 0:
            continue
        if g in first:
            cl.merge(first[g], u, "manual", force=True)
        else:
            first[g] = u

    # strong links
    links = ["person_id", "link_name"]
    for col in links:
        first = {}
        for u, v, multiple in zip(cl.idx, rows[col].values, rows["multiple"].values):
            if not isinstance(v, str) or v == "" or multiple:
                continue
            if v in first:
                cl.merge(first[v], u, col)
            else:
                first[v] = u

    # fuzzy similarity, greedy merge of the closest ones
    if typ == "pm":
        # same number of words: one more word often means another entity
        # ("Cummins Filtration" / "Cummins Filtration IP", "ArcelorMittal" / "ArcelorMittal R&D")
        pairs = [(fuzz.ratio(cl.units[i], cl.units[j]), i, j) for i in range(n) for j in range(i + 1, n)
                 if len(cl.units[i].split()) == len(cl.units[j].split())]
        threshold = THRESHOLD_PM
    else:
        pairs = [(score_pp(cl.units[i], cl.units[j]), i, j) for i in range(n) for j in range(i + 1, n)]
        threshold = THRESHOLD_PP
    for s, i, j in sorted(pairs, reverse=True):
        if s < threshold:
            break
        cl.merge(i, j, "fuzzy")

    if typ == "pp":
        # abbreviated first names: merge only if a single cluster is compatible
        for i in range(n):
            ci = cl.find(i)
            candidates = {cl.find(j) for j in range(n) if compatible_initials(cl.units[i], cl.units[j])}
            candidates = {c for c in candidates if cl.compatible(ci, c)}
            if len(candidates) == 1:
                cl.merge(i, candidates.pop(), "initials")

        # names seen only in transliteration offices
        for c in cl.roots():
            if cl.find(c) != c or cl.latin[c]:
                continue
            scores = sorted(((max(score_pp(a, b, initials=True) for a in cl.names[c] for b in cl.names[d]), d)
                             for d in cl.roots() if d != c and cl.latin[d]), reverse=True)
            if not scores or scores[0][0] < TRANSLIT_THRESHOLD:
                continue
            if len(scores) > 1 and scores[0][0] - scores[1][0] < TRANSLIT_GAP:
                continue
            cl.merge(c, scores[0][1], "translit")

    # names seen only in Cyrillic offices: phonetic key ("SHNEJDER EHLEKTRIK" / Schneider Electric,
    # "ZHAN DJUPON" / Jean Dupont), with a stricter threshold and gap to the second candidate
    _merge_phonetic(cl, typ)

    root = np.array([cl.find(i) for i in range(n)])
    methods = ["|".join(sorted(cl.methods[r])) for r in root]
    return root[cl.idx], np.array(methods, dtype=object)[root[cl.idx]]


def _merge_phonetic(cl: _Clusters, typ: str):
    """attaches each cluster seen only in Cyrillic offices to a Latin cluster of the family"""
    pm = typ == "pm"
    normalize = normalize_pm if pm else normalize_pp
    names = {}

    def compared_names(r):
        if r not in names:
            names[r] = set(cl.names[r]) | {normalize(x) for x in cl.sources[r]}
        return names[r]

    for c in cl.roots():
        if cl.find(c) != c or cl.latin[c] or not cl.cyrillic[c]:
            continue
        scores = sorted(((max(phonetic_score(a, b, pm) for a in compared_names(c) for b in compared_names(d)), d)
                         for d in cl.roots() if d != c and cl.latin[d]), reverse=True)
        if not scores or scores[0][0] < PHONETIC_THRESHOLD:
            continue
        target, method = scores[0][1], "phonetic"
        if len(scores) > 1 and scores[0][0] - scores[1][0] < PHONETIC_GAP:
            target = _break_tie(cl, c, [d for s, d in scores if scores[0][0] - s < PHONETIC_GAP])
            method = "phonetic_ids"
            if target is None:
                continue
        if cl.merge(c, target, method):
            names.pop(cl.find(c), None)
            names.pop(c, None)
            names.pop(target, None)


def _break_tie(cl: _Clusters, c: int, close: list):
    """
    Latin candidates equally close phonetically to the Cyrillic cluster c (close, from best to worst score);
    the identifiers (pm: siren, id_paysage; pp: idref) break the tie, otherwise None:
    - a single candidate shares an identifier with c: that one;
    - all candidates share the same identifier (an organization split into several Latin clusters,
      US row "Turbomeca" next to "Safran Helicopter Engines"): the largest one
    """
    cols = BLOCKING_IDS[cl.typ]
    sharing = [d for d in close if any(cl.ids[c][col] & cl.ids[d][col] for col in cols)]
    if len(sharing) == 1:
        return sharing[0]
    if any(set.intersection(*[cl.ids[d][col] for d in close]) for col in cols):
        return max(close, key=lambda d: len(cl.places[d]))
    return None


def cluster(df: pd.DataFrame) -> pd.DataFrame:
    """adds cluster_id (harmonized participant within its family) and merge_method"""
    df = df.sort_values(["docdb_family_id", "type"]).reset_index(drop=True)
    local_cluster = np.zeros(len(df), dtype=int)
    method = np.full(len(df), "", dtype=object)
    nb = df.groupby(["docdb_family_id", "type"])["unit"].transform("nunique")
    to_process = df.loc[nb > 1]
    groups = to_process.groupby(["docdb_family_id", "type"], sort=False)
    total = groups.ngroups
    print(f"   {total} family/type groups with several names to compare", flush=True)
    start = time.time()
    for k, ((_, typ), rows) in enumerate(groups, start=1):
        local_cluster[rows.index], method[rows.index] = _family_clusters(rows, typ)
        if k % 50000 == 0 or k == total:
            print(f"   {k}/{total} groups processed ({k / total:.0%}, {time.time() - start:.0f} s)", flush=True)
    df["cluster_local"] = local_cluster
    df["merge_method"] = method
    df["cluster_id"] = df["docdb_family_id"].astype(str) + "_" + df["type"] + "_" + df["cluster_local"].astype(str)
    return df.drop(columns="cluster_local")


# legal forms and small words in legal entity names written in capitals
