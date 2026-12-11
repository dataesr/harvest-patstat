"""
Harmonization of participants within DOCDB families.

First of all: rows of patent offices entered as applicants ("CIPO" in CA applications) are removed when the
application has other applicants (patstat/participants/exclusions.py; written to excluded_rows.csv).

Three steps:
1. grouping of the variants of the same participant within a family (cluster_id);
2. choice of a reference name per cluster (name_harmonized) and propagation of the identifiers
   (siren, id_paysage, idref, ror, grid) and attributes (category_libelle, esri) to the rows that lack them;
3. global matching (outside the family) of legal entities without an identifier
   from the names already identified elsewhere and from the Paysage dump;
then category_libelle and esri are completed and made consistent (patstat/participants/attributes.py: natural
person, category of the Paysage record, "Personne morale" by default, esri derived from the category), and ror / grid
harmonized (format, column, natural persons, value of the Paysage record of the id_paysage).

Grouping rules within a family, for the same type (pp / pm):
- two participants present in the same application with the same role (applicant / inventor)
  and different person_id are never merged;
- two participants with different identifiers (pm: siren, id_paysage; pp: idref) are not merged;
- strong links: same person_id, same normalized name; pm: same source name; pp: same corrected name
  when it is consistent with the source name;
- fuzzy similarity above a threshold, or compatible abbreviated first names ("J P Soyez" / "Soyez Jean Paul");
- names that only appear in transliteration offices (CN, KR, JP...) are attached
  to the closest candidate, if it clearly stands out from the others;
- then names seen only in Cyrillic offices (RU, UA, EA...) are attached by phonetic key to the
  Latin cluster of the family ("SHNEJDER EHLEKTRIK" / Schneider Electric; merge_method = phonetic); between
  equally close candidates, identifiers break the tie: only candidate with an identifier of the Cyrillic name, or
  candidates all sharing an identifier, attachment to the largest one (merge_method = phonetic_ids).

Identifiers are not used as links (except to break ties between phonetic candidates): they are sometimes carried by
the wrong row (co-applicants with the same siren, idref of an inventor on another one after an inverted correction).

For natural persons, the grouping key is the source name (name_corrected contains swaps
between inventors); for legal entities, the corrected name (checked against the siren).

Manual corrections (corrections_familles_brevets.xlsx: isin = key_appln_nr_person, cols = columns,
vals = values, separated by |): applied before any processing, they take precedence over everything else:
- the keys of the same correction row (with a name or an identifier) refer to the same participant
  and are grouped; two different manually corrected names are never merged;
- the manually corrected name becomes the reference name of the cluster;
- manually corrected identifiers are the only donors of the cluster when they exist,
  and a manually cleared cell is not filled again;
- a manually cleared identifier (siren, id_paysage, idref, ror, grid) means that the participant has none: at the
  end of the harmonization, it is removed from the other rows of the cluster (ids_refused: idref:manual_empty=...),
  with the siret starting with a removed siren, unless another correction of the cluster gives a value; the removed
  values are written to ids_removed_manual_empty.csv for checking.

Paysage successions: when several records with the same name follow one another (Université Grenoble Alpes COMUE,
2016, then EPE in 2020; Université Paris-Saclay COMUE then EPE...), each row receives the record valid at the
reference date of its family (earliest earliest_filing_date of the DOCDB family), including when the manual
correction pointed to another record of the group;
siren, idref, ror, grid and category_libelle are taken from the selected record, the former id_paysage is kept
in id_paysage_before_succession.

Structures without legal personality (Paysage: legal category "Sans personnalité juridique" and
structure-interne relation, e.g. SIGMA Clermont in Clermont Auvergne INP, Institut Agro Dijon in l'Institut Agro):
they have their own id_paysage, ror, grid, idref but the siren of their parent organisation; a siren
shared in this way is not reported as a global conflict, and id_paysage_parent gives the parent organisation
at the reference date of the family.

Name at the date (legal entities with a siren): Sirene name valid at the reference date of the family
(history of the legal units), formatted like name_harmonized: harmonized name of the same siren when it
matches, otherwise spelling of the words in the harmonized names ("KNDS FRANCE" -> "KNDS France").

Apart from manual corrections, name_corrected and the original identifiers are kept;
the added columns are cluster_id, merge_method, name_harmonized, ids_added, ids_refused (siren:name=...,
id_paysage:name=... original identifier incompatible with the applicant's name, see id_check; idref not
carried over by the siren: idref:siren_chain=... idref itself added by p08c, idref:siren_name=... name without a
distinctive word in common with the rows that carry this idref), name_to_check,
inconsistent_correction, manual_correction, id_paysage_before_succession, id_paysage_parent and
denomination_at_date; only the empty identifier cells are filled.
"""
import os
import time

import pandas as pd

from patstat.participants.columns import P08_COLUMNS
from patstat.participants.attributes import complete_attributes, harmonize_entities, harmonize_ror_grid
from patstat.participants.id_check import check_identifiers, load_paysage_names, references
from patstat.participants.corrections import CORRECTIONS_SHEET, apply_corrections, load_corrections  # noqa: F401
from patstat.participants.exclusions import exclude_offices
from patstat.participants.names import normalize_pm, normalize_pp
from patstat.participants.paysage import load_paysage, load_affiliations, load_successions, date_successions, attach, \
    foreign_usual_names, name_foreign_structures
from patstat.participants.propagation import apply_manual_empty, propagate_family, propagate_global
from patstat.participants.reference import reference_name
from patstat.participants.clustering import prepare, cluster
from patstat.participants.sirene import load_denominations, denomination_at_date, standardize_names
from patstat.participants.suffixes import cut_decisions


DATA_PATH = os.getenv("MOUNTED_VOLUME_TEST", "")
CORRECTIONS_PATH = os.path.join(os.path.dirname(DATA_PATH.rstrip("/")), "corrections_familles_brevets.xlsx")
# additional corrections (conflicts resolved in conflits_a_corriger.xlsx, INPI siren), applied after the others
ADDITIONAL_CORRECTIONS_PATH = os.path.join(DATA_PATH, "corrections_complementaires.xlsx")
SIRENE_PATH = os.path.join(os.path.dirname(DATA_PATH.rstrip("/")), "sirene", "unites_legales_historique.parquet")


def correction_paths() -> list:
    """corrections files: corrections_familles_brevets.xlsx in DATA_PATH if it is there (downloaded from Swift in
    production), otherwise in the parent folder (local machine); then corrections_complementaires.xlsx"""
    main = os.path.join(DATA_PATH, "corrections_familles_brevets.xlsx")
    return [main if os.path.exists(main) else CORRECTIONS_PATH, ADDITIONAL_CORRECTIONS_PATH]


def download_corrections():
    """production: corrections files fetched from Swift into DATA_PATH (no effect if PATSTAT_NO_SWIFT=1)"""
    from utils import swift  # local import: the library stays usable without Swift
    for file in ["corrections_familles_brevets.xlsx", "corrections_complementaires.xlsx"]:
        swift.download_object("patstat", file, os.path.join(DATA_PATH, file))


SIRENE_FILE = "unites_legales_historique.parquet"


def sirene_path() -> str:
    """Sirene history: in DATA_PATH if it is there (downloaded from Swift in production), otherwise in the
    sirene folder next to DATA_PATH (local machine)"""
    local = os.path.join(DATA_PATH, SIRENE_FILE)
    return local if os.path.exists(local) else SIRENE_PATH


def download_sirene():
    """production: Sirene history fetched from Swift into DATA_PATH (no effect if PATSTAT_NO_SWIFT=1)"""
    from utils import swift  # local import: the library stays usable without Swift
    swift.download_object("patstat", SIRENE_FILE, os.path.join(DATA_PATH, SIRENE_FILE))


def harmonize(part: pd.DataFrame, paysage_path: str = None, corrections_path=None,
              sirene_path: str = None) -> tuple:
    """
    returns the harmonized participants, the identifier conflicts within families and the global conflicts;
    corrections_path: one corrections file or a list of corrections files
    """
    start = time.time()
    part, excluded_rows = exclude_offices(part)
    if len(excluded_rows):
        print(f"0: {len(excluded_rows)} rows of patent offices entered as applicants removed "
              f"({', '.join(sorted(excluded_rows['name_source'].unique()))})", flush=True)
    if isinstance(corrections_path, (list, tuple)):
        corrections_path = [c for c in corrections_path if c and os.path.exists(c)] or None
    if corrections_path and (isinstance(corrections_path, list) or os.path.exists(corrections_path)):
        print(f"0: applying the manual corrections ({corrections_path})", flush=True)
        part = apply_corrections(part, load_corrections(corrections_path))
    else:
        print(f"0: corrections file not found ({corrections_path}), step skipped", flush=True)
    successions = None
    if paysage_path and os.path.exists(paysage_path):
        successions = load_successions(paysage_path)
        print(f"   Paysage successions: {successions['group'].nunique()} groups of successive records with the same "
              f"name", flush=True)
        part = date_successions(part.copy(), successions)
    print(f"1: preparation and normalization of the names ({len(part)} rows)", flush=True)
    df = prepare(part)
    print(f"2: grouping of the variants within families ({time.time() - start:.0f} s)", flush=True)
    df = cluster(df)
    print(f"   {df['cluster_id'].nunique()} harmonized participants", flush=True)
    print(f"3: choice of the reference name ({time.time() - start:.0f} s)", flush=True)
    paysage_names, paysage_sirens = ({}, {})
    if paysage_path and os.path.exists(paysage_path):
        paysage_names, paysage_sirens = load_paysage_names(paysage_path)
    sirene_ok = bool(sirene_path and os.path.exists(sirene_path))
    is_pm = df["type"] == "pm"
    cuts = cut_decisions(pd.unique(pd.concat([df.loc[is_pm, "name_corrected"],
                                              df.loc[is_pm, "name_source"]]).dropna()),
                         sirene_path if sirene_ok else None, paysage_names)
    print(f"   \"- ACRONYM\" suffixes: {sum(cuts.values())} names cut, "
          f"{len(cuts) - sum(cuts.values())} kept whole (Sirene, Paysage)", flush=True)
    df = reference_name(df, cuts)
    # rows whose corrected name differs from the name selected for their cluster (other than a mere spelling variant)
    # (comparison without accents, case, punctuation or legal forms)
    is_pp = df["type"] == "pp"
    df["name_to_check"] = False
    df.loc[is_pp, "name_to_check"] = (df.loc[is_pp, "name_corrected"].apply(normalize_pp) !=
                                      df.loc[is_pp, "name_harmonized"].apply(normalize_pp))
    df.loc[~is_pp, "name_to_check"] = (df.loc[~is_pp, "name_corrected"].apply(normalize_pm) !=
                                       df.loc[~is_pp, "name_harmonized"].apply(normalize_pm))
    df["inconsistent_correction"] = ~df["consistent"] & ~df["multiple"]
    print(f"   {df['name_to_check'].sum()} names to check, {df['inconsistent_correction'].sum()} inconsistent "
          f"corrections", flush=True)
    print(f"3b: check of the original siren and id_paysage (Paysage and Sirene names) ({time.time() - start:.0f} s)",
          flush=True)
    hist, sirens_read = None, set()
    if sirene_ok:
        sirens_read = set(df.loc[df["type"] == "pm", "siren"].dropna()) | set(paysage_sirens.values())
        hist = load_denominations(sirene_path, sirens_read)
    if paysage_names or hist is not None:
        df = check_identifiers(df, *references(paysage_names, paysage_sirens, hist))
    else:
        print("   neither Paysage dump nor Sirene history: check skipped", flush=True)
    print(f"4: propagation of the identifiers within families ({time.time() - start:.0f} s)", flush=True)
    df, family_conflicts = propagate_family(df)
    print(f"   {(df['ids_added'] != '').sum()} rows filled, {family_conflicts['key'].nunique()} clusters in "
          f"conflict", flush=True)
    paysage = None
    if paysage_path and os.path.exists(paysage_path):
        paysage = load_paysage(paysage_path)
        print(f"   Paysage dump loaded: {paysage['id_paysage'].nunique()} structures", flush=True)
    else:
        print(f"   Paysage dump not found ({paysage_path}), Paysage step skipped", flush=True)
    print(f"5: global matching of legal entities ({time.time() - start:.0f} s)", flush=True)
    affiliations = load_affiliations(paysage_path) if paysage is not None else None
    df, global_conflicts = propagate_global(df, paysage, successions, affiliations)
    df = attach(df, affiliations)
    if affiliations is not None:
        print(f"   {df['id_paysage_parent'].notna().sum()} rows of structures without legal personality "
              f"attached to their organisation", flush=True)
    print(f"   {(df['ids_added'] != '').sum()} rows filled in total, {global_conflicts['key'].nunique()} "
          f"keys in conflict", flush=True)
    print(f"5b: category (category_libelle), esri, ror, grid and identifiers per cluster "
          f"({time.time() - start:.0f} s)", flush=True)
    df = complete_attributes(df, paysage)
    df = harmonize_ror_grid(df, paysage)
    df, manual_gaps = harmonize_entities(df)
    if paysage is not None:
        df = name_foreign_structures(df, foreign_usual_names(paysage_path))
    print(f"6: formatting of the legal-entity names ({time.time() - start:.0f} s)", flush=True)
    df = standardize_names(df)
    if sirene_path and os.path.exists(sirene_path):
        print(f"7: Sirene name at the reference date of the family ({time.time() - start:.0f} s)", flush=True)
        missing = set(df.loc[df["type"] == "pm", "siren"].dropna()) - sirens_read
        if hist is None or missing:
            hist = pd.concat([hist, load_denominations(sirene_path, missing)], ignore_index=True)
        df = denomination_at_date(df, hist)
        print(f"   {df['denomination_at_date'].notna().sum()} rows; {hist['siren'].nunique()} siren in Sirene",
              flush=True)
    else:
        print(f"7: Sirene history not found ({sirene_path}), step skipped", flush=True)
    # last: a manually emptied identifier wins over the values carried by the other rows of the cluster
    df, manual_empty = apply_manual_empty(df)
    print(f"8: identifiers emptied by a manual correction: {len(manual_empty)} values removed from "
          f"{manual_empty['cluster_id'].nunique()} clusters ({(manual_empty['origin'] == 'original').sum()} original)",
          flush=True)
    print(f"end of the harmonization ({time.time() - start:.0f} s)", flush=True)
    df["manual_correction"] = df["manual_correction"].str.strip("|")
    df = df.drop(columns=["role_applt", "role_invt", "translit", "cyrillic", "multiple", "key_name", "link_name",
                          "consistent",
                          "country", "unit", "manual_name", "manual_group"])
    # manually corrected cells that differ from the reference of their cluster (to be fixed in the file)
    df.attrs["manual_gaps"] = manual_gaps
    df.attrs["excluded_rows"] = excluded_rows
    df.attrs["manual_empty"] = manual_empty
    return df, family_conflicts, global_conflicts


def format_p08(df: pd.DataFrame) -> pd.DataFrame:
    """output in the format of part_p08_dwnld.csv: name_corrected and name_corrige filled with the harmonized name
    (when it exists), harmonization working columns removed"""
    out = df.copy()
    harmonized = out["name_harmonized"].notna() & (out["name_harmonized"] != "")
    for col in ["name_corrected", "name_corrige"]:
        out.loc[harmonized, col] = out.loc[harmonized, "name_harmonized"]
    return out[[c for c in P08_COLUMNS if c in out.columns]]


def write_outputs(part_harmo: pd.DataFrame, family_conflicts: pd.DataFrame, global_conflicts: pd.DataFrame):
    """part_p08_harmonise.csv in the format of part_p08_dwnld.csv; part_p08_harmonise_complet.csv with the working
    columns (cluster_id, merge_method, ids_added...) for checks; conflict files"""
    part_harmo.to_csv(os.path.join(DATA_PATH, "part_p08_harmonise_complet.csv"), sep="|", encoding="utf-8",
                      index=False)
    format_p08(part_harmo).to_csv(os.path.join(DATA_PATH, "part_p08_harmonise.csv"), sep="|", encoding="utf-8",
                                  index=False)
    family_conflicts.to_csv(os.path.join(DATA_PATH, "conflits_ids_famille.csv"), sep="|", encoding="utf-8",
                            index=False)
    global_conflicts.to_csv(os.path.join(DATA_PATH, "conflits_ids_globaux.csv"), sep="|", encoding="utf-8",
                            index=False)
