"""
Choice of the reference name of each harmonized participant (name_harmonise).
"""
from collections import defaultdict

import numpy as np
import pandas as pd
from rapidfuzz import fuzz

from patstat.participants.corrections import _manual
from patstat.participants.formatting import RE_PARENTHESIS, RE_ACRONYM_SUFFIX, _capitalize, _uniform_case, _word_class, _accent_count, _transfer_accents, format_pm, format_pp
from patstat.participants.names import _base, is_non_latin, normalize_pm
from patstat.participants.suffixes import cut


def _word_frequencies(keys: pd.Series) -> dict:
    count = defaultdict(int)
    for key in keys.dropna():
        for word in key.split():
            count[word] += 1
    return count


def _choose_class(classes: list, freq: dict, typ: str) -> str:
    """
    classes: one entry (class, weight, nb_words, initials, supported) per spelling of the same cluster
    - pp: spellings without initials win ("Pin Jean-Philippe" rather than "Pin Jean-Philippe R.");
    - pm: corrected names confirmed by a source name come first ("Arkema France" / "Arkema");
    - the most frequent spelling, on a tie the most complete one;
    - between close variants of comparable weight (at least half), the most common word of the database
      breaks the tie for typos ("Sebastien" / "Sebasten", "Jules" / "Jule").
    """
    if typ == "pp" and any(c[3] == 0 for c in classes):
        classes = [c for c in classes if c[3] == 0]
    if typ == "pm" and any(c[4] for c in classes):
        classes = [c for c in classes if c[4]]
    classes = sorted(classes, key=lambda c: (c[1], c[2]), reverse=True)
    best = classes[0]
    close = [c[0] for c in classes if c[2] == best[2] and c[1] >= best[1] / 2
             and fuzz.ratio(c[0], best[0]) >= 80]
    if len(close) > 1:
        common = set.intersection(*(set(p.split()) for p in close))

        def frequency(c):
            return min((freq.get(m, 0) for m in set(c.split()) - common), default=0)
        return max(close, key=lambda c: (frequency(c), c == best[0]))
    return best[0]


def _renaming(group: pd.DataFrame) -> str:
    """
    pm: corrected name with no resemblance to the source names of the cluster, carried by the same siren (or without
    siren): it is the current name after a merger or a change of name ("Sagem Défense Sécurité" -> "Safran Electronics
    & Defense"); returns None if there is none
    """
    sources = {normalize_pm(n) for n in group["name_source"].dropna()}
    source_sirens = set()
    candidates = defaultdict(float)
    for corr, siren, weight in zip(group["name_corrected"], group["siren"], group["weight"]):
        if not isinstance(corr, str):
            continue
        key = normalize_pm(corr)
        if any(fuzz.token_set_ratio(key, src) >= 80 for src in sources):
            if isinstance(siren, str):
                source_sirens.add(siren)
        else:
            candidates[(corr, siren if isinstance(siren, str) else "")] += weight
    valid = {k: v for k, v in candidates.items() if not k[1] or not source_sirens or k[1] in source_sirens}
    if not valid:
        return None
    return max(valid, key=valid.get)[0]


def reference_name(df: pd.DataFrame, cuts: dict = None) -> pd.DataFrame:
    """
    reference name of each cluster, built from the source names (name_corrected contains
    inversions between inventors and impoverished spellings):
    - choice of the most frequent spelling (transliteration offices: one quarter, non-Latin names excluded);
    - accents, hyphens and apostrophes taken from the other spellings; titles and single initials removed;
    - pm: new name when the corrected name indicates a change of name;
    - otherwise, most frequent corrected name.
    cuts: name -> whether to remove the "- ACRONYM" suffix (suffixes.cut_decisions)
    """
    d = df[["cluster_id", "type", "name_source", "name_corrected", "siren", "translit", "consistent",
            "multiple"]].copy()
    d["weight"] = np.where(d["translit"], 0.25, 1.0)
    usable = d["name_source"].notna() & ~d["name_source"].apply(is_non_latin) & ~d["multiple"]
    usable &= ~d["name_source"].astype(str).str.contains(",,", regex=False)
    is_pp = d["type"] == "pp"

    # pp: surnames seen before a comma in the cluster, to order names without a comma
    commas = d.loc[is_pp & usable & d["name_source"].str.contains(",", regex=False)]
    surnames = commas.assign(sn=commas["name_source"].str.split(",").str[0].apply(
        lambda a: {_base(m) for m in a.split()})).groupby("cluster_id")["sn"].agg(lambda s: set().union(*s))

    d["spelling"] = None
    d["initials"] = 0
    d["comma"] = False
    pp_ok = is_pp & usable
    forms = [format_pp(src, corr, surnames.get(cid, set())) for src, corr, cid in
             zip(d.loc[pp_ok, "name_source"], d.loc[pp_ok, "name_corrected"], d.loc[pp_ok, "cluster_id"])]
    d.loc[pp_ok, "spelling"] = [" ".join(f[0]) for f in forms]
    d.loc[pp_ok, "initials"] = [f[1] for f in forms]
    d.loc[pp_ok, "comma"] = [f[2] for f in forms]
    # pm: the corrected names have been checked (siren, Paysage); the source names contain noise
    # ("MONSIEUR ... AGISSANT AU NOM DE LA SOCIETE BIOKORTEX") and are used to confirm and to take the accents from
    # "- ACRONYM" suffix removed according to the decisions computed on Sirene and Paysage (suffixes.cut_decisions);
    # without a decision, only when the suffix is an acronym of the start of the name ("F-REG", "BIO-RAD" stay whole)
    def clean_pm(name):
        without_parentheses = RE_PARENTHESIS.sub("", name).strip()
        do_cut = cuts[name] if cuts and name in cuts else cut(name, set())
        if do_cut:
            return RE_ACRONYM_SUFFIX.sub("", without_parentheses).strip() or name.strip()
        return without_parentheses or name.strip()

    pm_ok = ~is_pp & d["name_corrected"].notna() & ~d["multiple"]
    d.loc[pm_ok, "spelling"] = d.loc[pm_ok, "name_corrected"].apply(clean_pm)
    pm_sources = d.loc[~is_pp & usable, ["cluster_id", "name_source"]].copy()
    pm_sources["spelling"] = pm_sources["name_source"].apply(clean_pm)
    # pm class without legal forms: "RENAULT S.A.S." confirms "Renault"
    pm_sources["class"] = pm_sources["spelling"].apply(lambda a: " ".join(sorted(normalize_pm(a).split())) or _word_class(a))
    d = d.loc[d["spelling"].notna() & (d["spelling"] != "")]
    d["class"] = [" ".join(sorted(normalize_pm(g).split())) or _word_class(g) if t == "pm" else _word_class(g)
                  for g, t in zip(d["spelling"], d["type"])]
    supports = set(zip(pm_sources["cluster_id"], pm_sources["class"]))
    d["supported"] = [(c, k) in supports for c, k in zip(d["cluster_id"], d["class"])]
    d["nb_words"] = d["class"].str.split().str.len()

    freq = {typ: _word_frequencies(d.loc[d["type"] == typ, "class"]) for typ in ("pp", "pm")}
    classes = d.groupby(["cluster_id", "class"], as_index=False).agg(
        type=("type", "first"), weight=("weight", "sum"), nb_words=("nb_words", "first"), initials=("initials", "min"),
        supported=("supported", "max"))
    several = classes["cluster_id"].duplicated(keep=False)
    choice = classes.loc[~several, ["cluster_id", "class"]]
    per_cluster = defaultdict(list)
    for cid, typ, *values in classes.loc[several, ["cluster_id", "type", "class", "weight", "nb_words", "initials",
                                                   "supported"]].itertuples(index=False):
        per_cluster[(cid, typ)].append(values)
    multi_choice = [(cid, _choose_class(v, freq[typ], typ)) for (cid, typ), v in per_cluster.items()]
    choice = pd.concat([choice, pd.DataFrame(multi_choice, columns=["cluster_id", "class"])], ignore_index=True)

    # spelling kept within the chosen class: comma (safe order), punctuation, mixed case, accents, frequency
    # pm: the case of corrected names is often automatic ("Gmbh", "Tno"): the source names of the same
    # class come first
    d["from_source"] = d["type"] == "pp"
    pm_sources = pm_sources.assign(type="pm", comma=False, from_source=True,
                                   weight=d.loc[~is_pp & usable, "weight"].reindex(pm_sources.index).fillna(1.0))
    kept = pd.concat([d, pm_sources[["cluster_id", "spelling", "class", "type", "comma", "from_source",
                                     "weight"]]], ignore_index=True).merge(choice, on=["cluster_id", "class"])
    stats = kept.groupby(["cluster_id", "spelling"], as_index=False).agg(
        type=("type", "first"), comma=("comma", "max"), weight=("weight", "sum"),
        from_source=("from_source", "max"))
    stats["punctuation"] = stats["spelling"].str.count(r"[-'’.+&]")
    stats["mixed"] = ~stats["spelling"].apply(_uniform_case)
    stats["accents"] = stats["spelling"].apply(_accent_count)
    stats = stats.sort_values(["cluster_id", "from_source", "comma", "mixed", "punctuation", "accents", "weight"],
                              ascending=[True, False, False, False, False, False, False])
    variants = pd.concat([d[["cluster_id", "spelling"]], pm_sources[["cluster_id", "spelling"]]]).groupby(
        "cluster_id")["spelling"].agg(lambda s: sorted(set(s)))  # fixed order: reproducible result
    best = stats.drop_duplicates("cluster_id")
    names = {}
    for cid, typ, spelling in zip(best["cluster_id"], best["type"], best["spelling"]):
        spelling = _transfer_accents(spelling, variants[cid])
        if typ == "pp":
            names[cid] = " ".join(_capitalize(m) if _uniform_case(m) else m for m in spelling.split()).replace(
                "'", "’")
        else:
            names[cid] = format_pm(spelling)

    # pm: change of name
    pm = df.loc[df["type"] == "pm", ["cluster_id", "name_source", "name_corrected", "siren", "translit"]].copy()
    pm["weight"] = np.where(pm["translit"], 0.25, 1.0)
    distinct = pm[["name_source", "name_corrected"]].dropna().drop_duplicates()
    distinct["renamed"] = [fuzz.token_set_ratio(normalize_pm(c), normalize_pm(s)) < 80
                           for s, c in zip(distinct["name_source"], distinct["name_corrected"])]
    pm = pm.merge(distinct, on=["name_source", "name_corrected"], how="left")
    to_test = pm.groupby("cluster_id")["renamed"].transform("max").fillna(False).astype(bool)
    for cid, g in pm.loc[to_test].groupby("cluster_id"):
        new_name = _renaming(g)
        if new_name:
            names[cid] = format_pm(new_name)

    # manually corrected name: takes precedence over everything else
    manual = df.loc[_manual(df, "name_corrected") & df["name_corrected"].notna(), ["cluster_id", "name_corrected"]]
    manual = manual.groupby("cluster_id")["name_corrected"].agg(lambda s: s.value_counts().index[0])
    names.update(manual.to_dict())

    df["name_harmonized"] = df["cluster_id"].map(names)

    # otherwise: most frequent corrected name of the cluster
    missing = df["name_harmonized"].isna()
    if missing.any():
        counts = df.loc[missing & df["name_corrected"].notna(), ["cluster_id", "name_corrected"]]
        majority = counts.groupby("cluster_id")["name_corrected"].agg(lambda s: s.value_counts().index[0])
        df.loc[missing, "name_harmonized"] = df.loc[missing, "cluster_id"].map(majority)
    df["name_harmonized"] = df["name_harmonized"].fillna(df["name_corrected"])
    return df
