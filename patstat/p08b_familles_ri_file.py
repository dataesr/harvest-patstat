"""
Publication of the corrected participants (correctp08b step).

With harmonization (p08c): part_p08_harmonise.csv (manual corrections of both files applied, names
harmonized in name_corrected / name_corrige) becomes part_p08.csv, read by p09, files_dataesr, comp_version...;
the original is kept once in part_p08_avant_harmonisation.csv (read again by p08c if it is rerun).

part_init_p05.csv, the memory read again by p05 at the next session, receives the harmonized values (names
included) of the keys present in part_p08_harmonise.csv; the other keys receive the manual corrections of both files
(the last row wins, as in p08c).

Without harmonization (harmonized=False): the manual corrections are applied directly to part_p08.csv and to
part_init_p05.csv, followed by the historical natural person / legal entity rules.
"""
import os
import shutil

import numpy as np
import pandas as pd

from patstat import dtypes_patstat_declaration as types
from patstat.participants.corrections import load_corrections
from patstat.participants.harmonization import correction_paths, download_corrections
from utils import swift

DATA_PATH = os.getenv('MOUNTED_VOLUME_TEST')

HARMONIZED = "part_p08_harmonise.csv"
BEFORE_HARMONIZATION = "part_p08_avant_harmonisation.csv"
INIT_BEFORE_HARMONIZATION = "part_init_p05_avant_harmonisation.csv"

# columns of part_init_p05.csv taken from part_p08_harmonise.csv (name_corrected: harmonized name)
CARRIED_COLUMNS = ["name_corrected", "type", "siren", "siret", "id_paysage", "idref", "ror", "grid", "rnsr", "oc",
                      "category_libelle", "esri", "sexe", "country_corrected"]


def pp_pm_rules(df: pd.DataFrame) -> pd.DataFrame:
    """historical rules for category_libelle / esri / sexe / siren depending on the type (non-harmonized rows)"""
    df = df.copy()
    pp, pm = df["type"] == "pp", df["type"] == "pm"
    df.loc[pp, ["category_libelle", "esri"]] = ["Personne physique", "AUTRE"]
    df.loc[pm & (df["category_libelle"] == "Personne physique"), "category_libelle"] = np.nan
    df.loc[pp & df["siren"].notna(), "siren"] = np.nan
    # legal entity without esri or with esri AUTRE: "Personne morale", AUTRE, no sexe
    df.loc[pm & (df["esri"].isna() | (df["esri"] == "AUTRE")), ["category_libelle", "esri", "sexe"]] = [
        "Personne morale", "AUTRE", np.nan]
    return df


def apply_long(df: pd.DataFrame, corrections: pd.DataFrame) -> pd.DataFrame:
    """applies corrections in long format (key_appln_nr_person, column, value) to all the rows of the key
    (part_init_p05.csv may contain a key on several rows); empty value -> NaN"""
    df = df.copy()
    known = corrections.loc[corrections["column"].isin(df.columns)]
    for col, g in known.groupby("column"):
        values = g.set_index("key_appln_nr_person")["value"].replace("", np.nan)
        rows = df["key_appln_nr_person"].isin(values.index)
        if df[col].dtype != object:
            df[col] = df[col].astype(object)
        df.loc[rows, col] = df.loc[rows, "key_appln_nr_person"].map(values).values
    return df


def carry_harmonized(old_part: pd.DataFrame, harmonized: pd.DataFrame) -> pd.DataFrame:
    """values of part_p08_harmonise.csv (empty ones included) copied onto the rows with the same key"""
    old_part = old_part.copy()
    ref = harmonized.drop_duplicates("key_appln_nr_person").set_index("key_appln_nr_person")
    rows = old_part["key_appln_nr_person"].isin(ref.index)
    keys = old_part.loc[rows, "key_appln_nr_person"]
    for col in [c for c in CARRIED_COLUMNS if c in old_part.columns and c in ref.columns]:
        if old_part[col].dtype != object:
            old_part[col] = old_part[col].astype(object)
        old_part.loc[rows, col] = keys.map(ref[col]).values
    return old_part


def familles_ri_file(harmonized: bool = True):
    os.chdir(DATA_PATH)
    download_corrections()
    corrections = load_corrections(correction_paths())

    swift.download_object('patstat', 'part_init_p05.csv', 'part_init_p05.csv')
    old_part = pd.read_csv("part_init_p05.csv", sep='|', dtype=types.part_init_types, encoding="utf-8",
                           engine="python").drop_duplicates()

    if harmonized:
        if not os.path.exists(HARMONIZED):
            raise FileNotFoundError(f"{HARMONIZED} not found: run p08c before correctp08b, "
                                    f"or run correctp08b without harmonization")
        part = pd.read_csv(HARMONIZED, sep="|", encoding="utf-8", engine="python", dtype=types.partfin_types)
        if not os.path.exists(BEFORE_HARMONIZATION):
            shutil.copy2("part_p08.csv", BEFORE_HARMONIZATION)
        if not os.path.exists(INIT_BEFORE_HARMONIZATION):
            shutil.copy2("part_init_p05.csv", INIT_BEFORE_HARMONIZATION)
        harmonized_rows = old_part["key_appln_nr_person"].isin(part["key_appln_nr_person"])
        others = corrections.loc[~corrections["key_appln_nr_person"].isin(part["key_appln_nr_person"])]
        old_part = apply_long(old_part, others)
        old_part.loc[~harmonized_rows] = pp_pm_rules(old_part.loc[~harmonized_rows])
        old_part = carry_harmonized(old_part, part)
        print(f"part_p08.csv: {len(part)} harmonized rows published; part_init_p05.csv: {harmonized_rows.sum()} "
              f"rows taken from the harmonization, manual corrections on "
              f"{old_part.loc[~harmonized_rows, 'key_appln_nr_person'].isin(others['key_appln_nr_person']).sum()} "
              f"other rows", flush=True)
    else:
        part = pd.read_csv("part_p08.csv", sep="|", encoding="utf-8", engine="python", dtype=types.partfin_types)
        part.to_csv("part_p08_backup.csv", sep="|", index=False)
        part = pp_pm_rules(apply_long(part, corrections))
        old_part = pp_pm_rules(apply_long(old_part, corrections))

    part.to_csv("part_p08.csv", sep="|", encoding="utf-8", index=False)
    swift.upload_object('patstat', 'part_p08.csv')
    old_part.to_csv("part_init_p05.csv", sep="|", encoding="utf-8", index=False)
    swift.upload_object('patstat', 'part_init_p05.csv')
