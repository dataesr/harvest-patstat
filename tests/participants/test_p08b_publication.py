import numpy as np
import pandas as pd

from patstat.p08b_familles_ri_file import apply_long, pp_pm_rules, carry_harmonized


def test_apply_long_all_rows_of_the_key():
    df = pd.DataFrame({"key_appln_nr_person": ["a", "a", "b"], "siren": ["1", "1", "2"], "type": ["pm"] * 3})
    c = pd.DataFrame({"key_appln_nr_person": ["a", "b"], "column": ["siren", "unknown"], "value": ["", "x"]})
    r = apply_long(df, c)
    assert r["siren"].isna().tolist() == [True, True, False]


def test_pp_pm_rules():
    df = pd.DataFrame({"type": ["pp", "pm", "pm"], "siren": ["1", "2", "3"], "sexe": ["M", "F", np.nan],
                       "category_libelle": [np.nan, "Personne physique", "Université"], "esri": [np.nan, np.nan, "ESR"]})
    r = pp_pm_rules(df)
    assert r["category_libelle"].tolist() == ["Personne physique", "Personne morale", "Université"]
    assert r["esri"].tolist() == ["AUTRE", "AUTRE", "ESR"]
    assert pd.isna(r.loc[0, "siren"]) and pd.isna(r.loc[1, "sexe"])


def test_carry_harmonized_empty_values_included():
    old = pd.DataFrame({"key_appln_nr_person": ["a", "a", "c"], "name_corrected": ["X", "X", "Z"],
                        "idref": ["i1", "i1", "i3"], "name_clean": ["x", "x", "z"]})
    h = pd.DataFrame({"key_appln_nr_person": ["a"], "name_corrected": ["Nom harmonisé"], "idref": [np.nan],
                      "name_corrige": ["Nom harmonisé"]})
    r = carry_harmonized(old, h)
    assert r["name_corrected"].tolist() == ["Nom harmonisé", "Nom harmonisé", "Z"]
    assert r["idref"].isna().tolist() == [True, True, False]
    assert list(r.columns) == list(old.columns)
