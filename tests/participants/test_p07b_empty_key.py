import pandas as pd

from patstat.p07b_clean_participants_entp import key_filled, key_name, propagate_filled_key


def _entp():
    # part_entp is read with fillna(''): missing keys are empty strings
    return pd.DataFrame({"inpadoc_family_id": ["1", "1", "1", "1", "2"],
                         "name_corrected": ["", "", "Alpha", "Alpha", ""],
                         "siren": ["900000027", "", "900000019", "", ""],
                         "psn_id": ["7", "", "8", "8", ""]})


def test_key_filled():
    assert key_filled(_entp(), ["inpadoc_family_id", "name_corrected"]).tolist() == [False, False, True, True,
                                                                                         False]


def test_no_transfer_by_empty_name():
    res = propagate_filled_key(_entp(), ["inpadoc_family_id", "name_corrected"], ["siren"], mode="unique")
    # same filled name in the family: transfer done
    assert res.loc[3, "siren"] == "900000019"
    # two applicants without a corrected name in family 1: no transfer
    assert res.loc[1, "siren"] == ""


def test_no_transfer_by_empty_psn_id():
    df = _entp().assign(siren_psn=lambda d: d["siren"])
    res = propagate_filled_key(df, ["psn_id"], ["siren_psn"], mode="majority", overwrite=True)
    assert res.loc[1, "siren_psn"] == "" and res.loc[4, "siren_psn"] == ""


def test_identical_source_name_without_corrected_name():
    # without a corrected name: matching by normalised source name (same applicant spelled alike), not by empty key
    df = pd.DataFrame({"inpadoc_family_id": ["1", "1", "1"], "name_corrected": ["", "", ""],
                       "name_source": ["BETA INDUSTRIE", "Beta Industrie", "EPSILON CONSEIL"],
                       "siren": ["900000027", "", ""]})
    df["key_name"] = key_name(df)
    res = propagate_filled_key(df, ["inpadoc_family_id", "key_name"], ["siren"], mode="unique")
    assert res["siren"].tolist() == ["900000027", "900000027", ""]
