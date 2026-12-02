import numpy as np
import pandas as pd

from patstat.p05_create_participants_xgboost import remove_shifted_names


def _application(rows):
    return pd.DataFrame(rows, columns=["key_appln_nr", "invt_seq_nr", "name_source", "name_corrected", "idref",
                                         "sexe", "oc", "siren"])


def test_name_of_another_inventor_removed():
    df = _application([
        ["US1", 1, "DUPONT Jean", "Martin Paul", "idref1", "M", "http://orcid", np.nan],
        ["US1", 2, "MARTIN Paul", "Martin Paul", np.nan, "M", np.nan, np.nan],
    ])
    res = remove_shifted_names(df)
    assert res.loc[0, ["name_corrected", "idref", "sexe", "oc"]].isna().all()
    # the legitimate row is left untouched
    assert res.loc[1, "name_corrected"] == "Martin Paul" and res.loc[1, "sexe"] == "M"


def test_names_swapped_between_two_inventors():
    df = _application([
        ["US1", 1, "DUPONT Jean", "Martin Paul", np.nan, "M", np.nan, np.nan],
        ["US1", 2, "MARTIN Paul", "Dupont Jean", np.nan, "M", np.nan, np.nan],
    ])
    res = remove_shifted_names(df)
    assert res["name_corrected"].isna().all()


def test_cases_kept():
    df = _application([
        # variant of the same name (order, accents, case): consistent
        ["FR1", 1, "DUPONT Jean", "Jean Dupont", "idref1", "M", np.nan, np.nan],
        # transliterated name (CN) unrelated to the other inventors: kept
        ["CN1", 1, "LUOWEN DEBO", "Robert Lebon", "idref2", "M", np.nan, np.nan],
        ["CN1", 2, "MALI ANNA", "Marie Anne", np.nan, "F", np.nan, np.nan],
        # applicant (invt_seq_nr = 0) involved: name often right, kept
        ["EP1", 0, "MARTIN Paul", np.nan, np.nan, np.nan, np.nan, np.nan],
        ["EP1", 1, "PAUL Martine", "Martin Paul", "idref3", "M", np.nan, np.nan],
        # corrected name equal to the source name of an inventor of ANOTHER application: kept
        ["WO1", 1, "DURAND Luc", "Bernard Luc", np.nan, "M", np.nan, np.nan],
        ["WO2", 1, "BERNARD Luc", "Bernard Luc", np.nan, "M", np.nan, np.nan],
    ])
    res = remove_shifted_names(df)
    pd.testing.assert_frame_equal(res, df)


def test_rank_as_text_and_missing_columns():
    df = pd.DataFrame({"key_appln_nr": ["US1", "US1"], "invt_seq_nr": ["1", "2"],
                       "name_source": ["DUPONT Jean", "MARTIN Paul"], "name_corrected": ["Martin Paul", np.nan]})
    res = remove_shifted_names(df)
    assert pd.isna(res.loc[0, "name_corrected"])


def test_old_cluster_name_of_other_inventor_removed():
    df = pd.DataFrame({"key_appln_nr": ["US1", "US1", "FR1"], "invt_seq_nr": [1, 2, 1],
                       "name_source": ["DUPONT Jean", "MARTIN Paul", "DUPONT Jean"],
                       "name_corrected": [np.nan, "Martin Paul", np.nan],
                       "old_name": ["Martin Paul", "Martin Paul", "Jean Dupont"], "idref": ["idref1", np.nan, "idref2"]})
    res = remove_shifted_names(df)
    assert pd.isna(res.loc[0, "old_name"])
    # only old_name at fault: the idref (already checked by p06b on name_corrige) is left untouched
    assert res.loc[0, "idref"] == "idref1"
    assert res.loc[1, "old_name"] == "Martin Paul" and res.loc[2, "old_name"] == "Jean Dupont"
