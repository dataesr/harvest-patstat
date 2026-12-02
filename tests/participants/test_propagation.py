import numpy as np
import pandas as pd

from patstat.participants.propagation import propagate


def df(**cols):
    return pd.DataFrame(cols)


def test_unique_fills_only_empty_cells_and_only_if_value_unique():
    d = df(fam=[1, 1, 1, 2, 2, 2], name=["a"] * 6, siren=["1", None, "", "1", "2", None])
    res = propagate(d, ["fam", "name"], ["siren"], mode="unique")
    assert res["siren"].tolist() == ["1", "1", "1", "1", "2", None]


def test_majority_overwrites_but_ignores_empty_values():
    d = df(fam=[1] * 5, name=["a"] * 5, country=["FR", "", "", "DE", "FR"])
    res = propagate(d, ["fam", "name"], ["country"], mode="majority", overwrite=True)
    assert res["country"].tolist() == ["FR"] * 5
    # all empty: nothing is erased or invented
    d2 = df(fam=[1, 1], name=["a", "a"], country=["", ""])
    assert propagate(d2, ["fam", "name"], ["country"], mode="majority", overwrite=True)["country"].tolist() == ["", ""]


def test_majority_tie_first_value():
    d = df(fam=[1] * 4, name=["a"] * 4, country=["DE", "FR", "FR", "DE"])
    assert set(propagate(d, ["fam", "name"], ["country"], mode="majority", overwrite=True)["country"]) == {"DE"}


def test_donors_receivers_and_block():
    d = df(fam=[1, 1, 1], pos=[1, 1, 1], office=["FR", "US", "CN"], name=["Thales", None, None],
           siren=["552059024", None, "999"])
    res = propagate(d, ["fam", "pos"], ["name", "siren"], mode="unique",
                   donors=(d["office"] == "FR") & d["name"].notna(),
                   receivers=(d["office"] != "FR") & d["name"].isna(), overwrite=True, block=True)
    assert res["name"].tolist() == ["Thales"] * 3
    assert res["siren"].tolist() == ["552059024"] * 3


def test_non_unique_block_no_carry_over():
    d = df(fam=[1, 1, 1], pos=[1, 1, 1], name=["A", "A", None], siren=["1", "2", None])
    res = propagate(d, ["fam", "pos"], ["name", "siren"], mode="unique", block=True)
    assert pd.isna(res.loc[2, "name"])


def test_uniqueness_key_wider_than_key():
    # corrected name unique per (family, applicant rank), carried over per (family, rank, source name)
    d = df(fam=[1, 1, 1, 1], rang=[1, 1, 1, 2], src=["THALES SA", "THALES", "THALES", "X"],
           corr=["Thales", "Thales", None, None])
    res = propagate(d, ["fam", "rang", "src"], ["corr"], mode="unique", unique_key=["fam", "rang"])
    assert res["corr"].tolist()[:3] == ["Thales"] * 3 and pd.isna(res.loc[3, "corr"])
    d.loc[1, "corr"] = "Thales Avionics"  # two names for rank 1: no more carry-over
    res = propagate(d, ["fam", "rang", "src"], ["corr"], mode="unique", unique_key=["fam", "rang"])
    assert pd.isna(res.loc[2, "corr"])


def test_missing_keys_ignored():
    d = df(fam=[1, 1, np.nan], name=["a", "a", "a"], siren=["1", None, None])
    res = propagate(d, ["fam", "name"], ["siren"])
    assert res["siren"].tolist()[:2] == ["1", "1"] and pd.isna(res.loc[2, "siren"])
