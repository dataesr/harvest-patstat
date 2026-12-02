"""
Entity rules: distribution of the rows of the same name between the companies of a group
(Airbus Operations SAS / GmbH / Ltd / S.L., STMicroelectronics SA / S.r.l. / sites...).

Tables: data/entity_groups.csv (rows concerned) and data/entities.csv (entities, patterns, identifiers).

Entity of a row:
1. first entity (priority order) whose pattern matches the source name; in transliteration offices
   (CN, JP, KR...), an entity defined by a legal form (country filled in) is only kept if
   it agrees with country_corrected (forms there are often fanciful), unless the group declares
   its forms reliable (translit_forms = 1);
2. otherwise the entity of the country (country_corrected);
3. otherwise the single entity of the other rows of the group in the family; if the family has several:
   the form of the name if it is one of them, otherwise the entity of the family that is not already carried by a
   co-applicant of the same application (country first);
4. otherwise the form of the name, even unconfirmed.

entity_rules returns corrections in the isin / cols / vals format, for the rows whose siren
does not match the selected entity (with its name), or whose name is not that of the selected site;
rows with multiple siren ("a,, b") and entities marked leave_as_is = 1 are not modified.
"""
import csv
import os
import re

import pandas as pd

from patstat.participants.names import DATA_DIR, TRANSLIT_AUTHS, is_multiple, ascii_lowercase, normalize_pm

ISIN_SIZE = 800  # keys per correction row (Excel cell < 32,767 characters)


def _table(file: str) -> pd.DataFrame:
    with open(os.path.join(DATA_DIR, file), encoding="utf-8") as f:
        lines = [l for l in f if not l.startswith("#")]
    return pd.DataFrame(list(csv.DictReader(lines, delimiter="\t"))).fillna("")


def load_entities() -> tuple:
    groups = _table("entity_groups.csv")
    entities = _table("entities.csv")
    entities["priority"] = entities["priority"].astype(int)
    return groups, entities.sort_values(["group", "priority"]).reset_index(drop=True)


def _legal_form(name: str, ents: pd.DataFrame) -> str:
    n = ascii_lowercase(name) if isinstance(name, str) else ""
    for code, pattern in zip(ents["code"], ents["pattern"]):
        if pattern and re.search(pattern, n):
            return code
    return ""


def classify(df: pd.DataFrame, group: dict, ents: pd.DataFrame) -> pd.DataFrame:
    """rows of the group with their entity (entity column, '' if undetermined)"""
    pm = df.loc[df["type"] == "pm"]
    src_key = pm["name_source"].apply(normalize_pm)
    harmo_key = pm["name_harmonized"].apply(normalize_pm) if "name_harmonized" in pm else src_key
    sel = src_key.str.contains(group["selection"]) | harmo_key.str.contains(group["selection"])
    if group["exclusion"]:
        sel &= ~pm["name_source"].fillna("").apply(ascii_lowercase).str.contains(group["exclusion"])
    s = pm.loc[sel].copy()
    if s.empty:
        return s.assign(entity="")
    by_country = ents.loc[ents["country"] != ""].drop_duplicates("country", keep=False).set_index("country")["code"]
    entity_country = ents.set_index("code")["country"]
    s["f"] = s["name_source"].apply(lambda n: _legal_form(n, ents))
    s["c"] = s["country_corrected"].map(by_country).fillna("")
    translit = s["appln_auth"].isin(TRANSLIT_AUTHS)
    country_f = s["f"].map(entity_country).fillna("")
    reliable = ~translit | (country_f == "") | (s["f"] == s["c"]) | (group.get("translit_forms", "0") == "1")
    s["entity"] = s["f"].where((s["f"] != "") & reliable, "")
    s.loc[(s["entity"] == "") & ~translit, "entity"] = s["c"]
    # 3. entities of the family
    known = s.loc[s["entity"] != ""].groupby("docdb_family_id")["entity"].agg(set)
    s["application"] = s["key_appln_nr_person"].str.split("_").str[0].str.strip()
    for i in s.index[s["entity"] == ""]:
        fam = known.get(s.at[i, "docdb_family_id"], set())
        f, c = s.at[i, "f"], s.at[i, "c"]
        if len(fam) == 1:
            s.at[i, "entity"] = next(iter(fam))
        elif len(fam) > 1:
            if f in fam:
                s.at[i, "entity"] = f
                continue
            others = s.loc[(s["application"] == s.at[i, "application"]) & (s.index != i), "f"]
            candidates = fam - set(others)
            s.at[i, "entity"] = c if c in candidates else (next(iter(candidates)) if len(candidates) == 1 else "")
    # 4. unconfirmed form
    s.loc[s["entity"] == "", "entity"] = s["f"]
    return s


def entity_rules(df: pd.DataFrame, source: str = "règles d'entités") -> tuple:
    """returns (isin/cols/vals corrections, row-by-row detail)"""
    groups, entities = load_entities()
    detail, corrections = [], []
    for g in groups.to_dict("records"):
        ents = entities.loc[entities["group"] == g["group"]]
        fr_records = set(g["fr_records"].split())
        s = classify(df, g, ents)
        info = ents.set_index("code")
        # multiple siren ("a,, b"): left as they are (manual decision)
        s = s.loc[(s["entity"] != "") & ~s["siren"].apply(is_multiple)]
        for r in s.itertuples():
            e = info.loc[r.entity]
            if e["leave_as_is"] == "1":
                continue
            if not e["siren"]:  # foreign entity
                if isinstance(r.siren, str) and r.siren:
                    cols, vals = ["siren", "siret"], ["", ""]
                    if r.id_paysage in fr_records:
                        cols.append("id_paysage")
                        vals.append("")
                    detail.append((g["group"], r.entity, r.key_appln_nr_person, r.name_source, r.siren,
                                   "|".join(cols), "|".join(vals)))
                continue
            cols, vals = [], []
            if r.siren != e["siren"]:
                cols, vals = ["siren", "siret", "id_paysage", "idref"], [e["siren"], e["siret"], e["id_paysage"],
                                                                         e["idref"]]
            # name: when the siren changes, or for a site ("(Crolles 2)") filed under another name
            rename = bool(cols) or "(" in e["name"]
            if rename and normalize_pm(r.name_corrected) != normalize_pm(e["name"]):
                cols.append("name_corrected")
                vals.append(e["name"])
            if cols:
                detail.append((g["group"], r.entity, r.key_appln_nr_person, r.name_source, r.siren,
                               "|".join(cols), "|".join(vals)))
    detail = pd.DataFrame(detail, columns=["group", "entity", "key_appln_nr_person", "name_source", "siren_before",
                                           "cols", "vals"])
    for (group, entity, cols, vals), d in detail.groupby(["group", "entity", "cols", "vals"]):
        keys = d["key_appln_nr_person"].tolist()
        for k in range(0, len(keys), ISIN_SIZE):
            corrections.append({"isin": "|".join(keys[k:k + ISIN_SIZE]), "cols": cols, "vals": vals,
                                "source": source, "name_harmonized": f"{group} ({entity})",
                                "commentaire": "règle d'entité : site ou forme juridique, pays, famille"})
    return pd.DataFrame(corrections, columns=["isin", "cols", "vals", "source", "name_harmonized", "commentaire"]), \
        detail
