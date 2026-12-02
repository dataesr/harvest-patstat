"""
Filling and consistency of category_libelle and esri (last attribute step of p08c).

Conventions of previous editions (p08b_familles_ri_file, requests_oa_from_doi):
- natural person: category_libelle = "Personne physique", esri = "AUTRE";
- legal entity without a category: "Personne morale", esri = "AUTRE";
- Paysage category of a company, a foreign institution or coming from ROR: "Personne morale", "AUTRE";
- other Paysage category (university, research organisation, hospital...): the category, "ESRI".

esri is therefore derived from category_libelle; the two columns used to be propagated separately within the family,
hence inconsistent pairs ("Personne morale" / "ESRI"). Manually corrected cells are never modified.
"""
import pandas as pd

from patstat.participants.corrections import _manual
from patstat.participants.names import is_multiple

NATURAL_PERSON = "Personne physique"
LEGAL_ENTITY = "Personne morale"
COMPANY_CATEGORIES = {"Personne morale", "Start-Up", "Entreprise", "Entreprise (ROR)",
                         "Petite & moyenne entreprise (SIRENE)", "Organisation professionnelle"}


def _empty(s: pd.Series) -> pd.Series:
    return s.isna() | (s.astype(str).str.strip() == "")


# project-specific labels for some Paysage categories, taken from the manual corrections
# (systematic renaming: same label for most rows and several structures, November 2026)
LABELS = {
    "École nationale supérieure d'ingénieurs": "École d'ingénieurs",
    "Institut ou école extérieur aux universités": "École d'ingénieurs",
    "Organisation internationale": LEGAL_ENTITY,
    "Établissement d'enseignement supérieur privé d'intérêt général": LEGAL_ENTITY,
}


def paysage_category(cat) -> tuple:
    """Paysage category (usualNameFr) -> (category_libelle, esri); (None, None) without a category"""
    if not isinstance(cat, str) or not cat.strip():
        return None, None
    cat = LABELS.get(cat.strip(), cat.strip())
    if cat in COMPANY_CATEGORIES or "étrang" in cat.lower() or cat.endswith("(ROR)"):
        return LEGAL_ENTITY, "AUTRE"
    return cat, "ESRI"


def esri_from_category(cat):
    """expected esri for a category; None if empty or multiple (no inference)"""
    if not isinstance(cat, str) or not cat.strip() or is_multiple(cat):
        return None
    if cat == NATURAL_PERSON or cat in COMPANY_CATEGORIES:
        return "AUTRE"
    return "ESRI"


def complete_attributes(df: pd.DataFrame, paysage: pd.DataFrame = None) -> pd.DataFrame:
    """fills category_libelle and esri and aligns esri with the category (except manual corrections)"""
    for col in ["category_libelle", "esri", "ids_added", "ids_refused"]:
        if col not in df.columns:
            df[col] = "" if col.startswith("ids_") else pd.NA
    df["ids_added"] = df["ids_added"].fillna("")
    df["ids_refused"] = df["ids_refused"].fillna("")
    man_cat, man_esri = _manual(df, "category_libelle"), _manual(df, "esri")
    pp, pm = df["type"] == "pp", df["type"] == "pm"

    # natural persons: fixed values (as in p08b)
    a = pp & ~man_cat & (df["category_libelle"] != NATURAL_PERSON)
    df.loc[a, "category_libelle"] = NATURAL_PERSON
    b = pp & ~man_esri & (df["esri"] != "AUTRE")
    df.loc[b, "esri"] = "AUTRE"
    print(f"   natural persons: {int(a.sum())} categories and {int(b.sum())} esri set", flush=True)

    # legal entities with an id_paysage: category of the Paysage record (with the project labels), which fills
    # an empty cell and replaces a different category
    n_paysage = 0
    if paysage is not None and "category" in paysage.columns:
        records = paysage.drop_duplicates("id_paysage").set_index("id_paysage")["category"]
        c = pm & ~man_cat & df["id_paysage"].notna() & (df["id_paysage"].astype(str) != "") & \
            ~df["id_paysage"].apply(is_multiple)
        raw = df.loc[c, "id_paysage"].map(records).fillna("")
        cat = raw.map(lambda x: paysage_category(x)[0]).dropna()
        cat = cat[df.loc[cat.index, "category_libelle"].fillna("") != cat]
        # project-specific label (absent from Paysage, other than "Personne morale") or record with a ROR category
        # (generic, imported): the current category is kept
        current = df.loc[cat.index, "category_libelle"].fillna("")
        paysage_cats = set(paysage["category"].dropna().str.strip())
        keep = (current != "") & (current != LEGAL_ENTITY) & \
            (~current.isin(paysage_cats) | raw[cat.index].str.endswith("(ROR)"))
        cat = cat[~keep]
        replaced = cat.index[~_empty(df.loc[cat.index, "category_libelle"]).values]
        df.loc[replaced, "ids_refused"] += "category_libelle:paysage=" + df.loc[replaced, "category_libelle"] + "|"
        df.loc[cat.index, "category_libelle"] = cat
        df.loc[cat.index, "ids_added"] += "category_libelle:paysage|"
        n_paysage = len(cat)
    # legal entities still without a category
    d = pm & ~man_cat & _empty(df["category_libelle"])
    df.loc[d, "category_libelle"] = LEGAL_ENTITY
    df.loc[d, "ids_added"] += "category_libelle:default|"
    # esri derived from the category: empty cells and inconsistent pairs
    expected = df.loc[pm, "category_libelle"].map(esri_from_category)
    e = expected.notna() & ~man_esri[pm] & (df.loc[pm, "esri"].fillna("") != expected)
    idx = e[e].index
    empty = int(_empty(df.loc[idx, "esri"]).sum())
    df.loc[idx, "esri"] = expected[idx]
    df.loc[idx, "ids_added"] += "esri:category|"
    print(f"   legal entities: {n_paysage} categories from the Paysage record, {int(d.sum())} \"Personne morale\" by "
          f"default; esri derived from the category for {len(idx)} rows ({empty} empty, {len(idx) - empty} "
          f"inconsistent)", flush=True)
    return df


# ---------------------------------------------------------------------------------------------------------------------
# ror and grid
RE_ROR = r"^0[a-z0-9]{6}[0-9]{2}$"
RE_GRID = r"^grid\.[0-9]+\.[0-9a-f]+$"


def _id_kind(value) -> str:
    """'ror', 'grid', 'multiple', 'vide' (empty) or 'invalide' (siren, registry number, truncated ror...)"""
    import re
    if not isinstance(value, str) or not value.strip():
        return "vide"
    if is_multiple(value):
        return "multiple"
    v = value.strip().lower().replace("https://ror.org/", "")
    if re.fullmatch(RE_ROR, v):
        return "ror"
    if re.fullmatch(RE_GRID, v):
        return "grid"
    return "invalide"


def _normalize(value) -> str:
    return value.strip().lower().replace("https://ror.org/", "") if isinstance(value, str) else value


def harmonize_ror_grid(df: pd.DataFrame, paysage: pd.DataFrame = None) -> pd.DataFrame:
    """
    ror and grid (except manually corrected cells):
    1. format: https://ror.org/ prefix and spaces removed; a grid in the ror column (or the reverse) moves to
       the right column if it is empty; invalid values (siren, registry number, truncated ror) are cleared;
    2. natural persons: ror and grid cleared;
    3. legal entities with an id_paysage: value of the Paysage record (single active identifier), which fills
       empty cells and replaces a different value;
    removed or replaced values are recorded in ids_refused (ror:format=..., ror:paysage=...).
    """
    for col in ["ror", "grid", "ids_added", "ids_refused"]:
        if col not in df.columns:
            df[col] = "" if col.startswith("ids_") else pd.NA
        if col.startswith("ids_"):
            df[col] = df[col].fillna("")
    man = {col: _manual(df, col) for col in ["ror", "grid"]}
    counts = {}
    # 1. format
    for col, other in [("ror", "grid"), ("grid", "ror")]:
        kind = df[col].map(_id_kind)
        ok = ~man[col] & kind.isin(["ror", "grid"])
        df.loc[ok, col] = df.loc[ok, col].map(_normalize)
        misplaced = ~man[col] & (kind == other)
        moved = misplaced & _empty(df[other]) & ~man[other]
        df.loc[moved, other] = df.loc[moved, col]
        df.loc[moved, "ids_added"] += f"{other}:from_{col}|"
        removed = (misplaced | (~man[col] & (kind == "invalide")))
        df.loc[removed, "ids_refused"] += f"{col}:format=" + df.loc[removed, col].astype(str) + "|"
        df.loc[removed, col] = pd.NA
        counts[col] = (int(moved.sum()), int(removed.sum()))
    # idref without prefix ("237907771" -> "idref237907771")
    if "idref" in df.columns:
        import re
        no_prefix = ~_manual(df, "idref") & df["idref"].fillna("").astype(str).str.fullmatch(r"[0-9]{8}[0-9Xx]")
        df.loc[no_prefix, "idref"] = "idref" + df.loc[no_prefix, "idref"].astype(str).str.upper()
        counts["idref"] = (int(no_prefix.sum()), 0)
    # 2. natural persons
    pp = df["type"] == "pp"
    n_pp = 0
    for col in ["ror", "grid"]:
        r = pp & ~man[col] & ~_empty(df[col])
        df.loc[r, "ids_refused"] += f"{col}:natural_person=" + df.loc[r, col].astype(str) + "|"
        df.loc[r, col] = pd.NA
        n_pp += int(r.sum())
    # 3. Paysage record
    n_record = {}
    if paysage is not None and "id_paysage" in df.columns:
        records = paysage.drop_duplicates("id_paysage").set_index("id_paysage")
        pm = (df["type"] == "pm") & df["id_paysage"].notna() & ~df["id_paysage"].apply(is_multiple)
        for col in ["ror", "grid"]:
            ref = df.loc[pm, "id_paysage"].map(records[col]).map(_normalize)
            ref = ref[ref.map(_id_kind) == col]
            target = ref.index[~man[col][ref.index]]
            current = df.loc[target, col]
            to_fill = target[_empty(current).values]
            to_replace = target[(~_empty(current) & (current != ref[target])).values]
            df.loc[to_replace, "ids_refused"] += f"{col}:paysage=" + df.loc[to_replace, col].astype(str) + "|"
            df.loc[to_fill.union(to_replace), col] = ref[to_fill.union(to_replace)]
            df.loc[to_fill, "ids_added"] += f"{col}:paysage|"
            df.loc[to_replace, "ids_added"] += f"{col}:paysage|"
            n_record[col] = (len(to_fill), len(to_replace))
    print(f"   ror / grid: moved to the right column {counts['ror'][0] + counts['grid'][0]}, malformed values "
          f"removed {counts['ror'][1] + counts['grid'][1]}, removed from natural persons {n_pp}; Paysage record: "
          + ", ".join(f"{c} filled {a} and replaced {b}" for c, (a, b) in n_record.items()), flush=True)
    return df


# ---------------------------------------------------------------------------------------------------------------------
# one person (cluster of a family): same identifiers, category and esri on all its rows
ENTITY_COLUMNS = {"pm": ["siren", "id_paysage", "idref", "ror", "grid", "rnsr", "category_libelle", "esri"],
                   "pp": ["idref", "oc"]}
# manually cleared cells that stay empty (IdRef removed after checking)
KEPT_EMPTY = {"idref"}


def _filled(sub: pd.DataFrame, col: str) -> pd.DataFrame:
    v = sub[["cluster_id", col]]
    return v.loc[~_empty(v[col]) & ~v[col].astype(str).str.contains(",,", regex=False)]


def _unique_ref(sub: pd.DataFrame, col: str) -> pd.Series:
    """value per cluster when it is the only one filled in"""
    v = _filled(sub, col).drop_duplicates()
    n = v.groupby("cluster_id")[col].transform("size")
    return v.loc[n == 1].set_index("cluster_id")[col]


def _majority_ref(sub: pd.DataFrame, col: str) -> pd.Series:
    """value per cluster covering more than half of the filled values"""
    v = _filled(sub, col)
    counts = v.groupby(["cluster_id", col]).size().reset_index(name="n")
    counts["total"] = counts.groupby("cluster_id")["n"].transform("sum")
    counts = counts.loc[counts["n"] / counts["total"] > 0.5]
    return counts.set_index("cluster_id")[col]


def companies_named_after_inventor(df: pd.DataFrame) -> pd.Series:
    """legal entities whose normalized name is that of an inventor of the same family (the inventor's company, or
    inventor entered as a legal-entity applicant): excluded from the per-cluster harmonization"""
    from patstat.participants.names import normalize_pp
    key = df["docdb_family_id"].astype(str) + "|" + df["name_harmonized"].fillna("").map(normalize_pp)
    inventors = set(key[(df["type"] == "pp") & (df["name_harmonized"].fillna("") != "")])
    return (df["type"] == "pm") & key.isin(inventors)


def harmonize_entities(df: pd.DataFrame) -> tuple:
    """
    all rows of the same cluster (participant of a family) take the same values:
    legal entities: siren, id_paysage, idref, ror, grid, rnsr, category_libelle, esri;
    natural persons: idref, oc;
    cluster reference: manually corrected value if it is unique in the cluster, otherwise the majority
    value (more than half of the filled values); esri is then derived from the category;
    companies named after an inventor of the family are excluded; manually cleared cells are
    filled, except idref; other manually corrected cells are not modified: those that differ
    from the reference are returned (to be fixed in the corrections file)
    """
    for col in ["ids_added", "ids_refused"]:
        df[col] = df[col].fillna("") if col in df.columns else ""
    excluded = companies_named_after_inventor(df)
    gaps, counts = [], {}
    for typ, columns in ENTITY_COLUMNS.items():
        sub = df.loc[(df["type"] == typ) & ~excluded & df["cluster_id"].notna()]
        for col in columns:
            if col not in df.columns:
                continue
            manual = _manual(sub, col)
            ref = _unique_ref(sub.loc[manual], col).combine_first(_majority_ref(sub, col))
            if col == "esri" and "category_libelle" in sub.columns:
                # category already harmonized above (sub is a copy taken before the loop)
                cat = df.loc[sub.index, ["cluster_id", "category_libelle"]]
                derived = _unique_ref(cat, "category_libelle").map(esri_from_category)
                ref = derived.dropna().combine_first(ref)
            r = sub["cluster_id"].map(ref)
            diff = r.notna() & (sub[col].fillna("").astype(str) != r.fillna("").astype(str))
            manual_empty = manual & _empty(sub[col])
            modifiable = ~manual | (manual_empty & (col not in KEPT_EMPTY))
            to_change = diff[diff & modifiable].index
            replaced = to_change[~_empty(df.loc[to_change, col]).values]
            df.loc[replaced, "ids_refused"] += f"{col}:cluster=" + df.loc[replaced, col].astype(str) + "|"
            df.loc[to_change, col] = r[to_change]
            df.loc[to_change, "ids_added"] += f"{col}:cluster|"
            counts[(typ, col)] = (len(to_change) - len(replaced), len(replaced))
            m = diff & manual & ~modifiable & ~(manual_empty & (col in KEPT_EMPTY))
            if m.any():
                gaps.append(pd.DataFrame({"key_appln_nr_person": sub.loc[m, "key_appln_nr_person"],
                                          "cluster_id": sub.loc[m, "cluster_id"], "column": col,
                                          "value": sub.loc[m, col], "reference": r[m],
                                          "name_harmonized": sub.loc[m, "name_harmonized"]}))
    gaps = pd.concat(gaps, ignore_index=True) if gaps else pd.DataFrame(
        columns=["key_appln_nr_person", "cluster_id", "column", "value", "reference", "name_harmonized"])
    txt = ", ".join(f"{t} {c} +{a}/~{r}" for (t, c), (a, r) in counts.items() if a + r)
    print(f"   clusters: {txt or 'no change'} (+ filled / ~ replaced); {int(excluded.sum())} rows "
          f"of companies named after an inventor excluded; {len(gaps)} manually corrected cells differ "
          f"from the reference of their cluster", flush=True)
    return df, gaps
