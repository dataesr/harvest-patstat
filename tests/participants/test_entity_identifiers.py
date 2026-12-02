import numpy as np
import pandas as pd
import pytest

from patstat import parallel
from patstat.participants import identifiers as ids
from patstat.participants.entity_rules import entity_rules
from patstat.participants.similarity import compatible_initials, score_pp


@pytest.mark.parametrize("value, expected", [("552 059 024", "552059024"), ("552-059-024", "552059024"),
                                              ("000000000", None), ("55205902", None), (np.nan, None),
                                              ("nan", None)])
def test_clean_siren(value, expected):
    assert ids.clean_siren_value(value) == expected


def test_complete_siren_from_siret():
    siren = pd.Series(["", None, "111111111"])
    siret = pd.Series(["55205902400013", "42091691800048", "99999999900011"])
    assert ids.complete_siren_from_siret(siren, siret).tolist() == ["552059024", "420916918", "111111111"]


def test_split_siret_tuples():
    siret = pd.Series(["('39939558100032', ' 34145938600320')", "42091691800048", None])
    s, n = ids.split_siret_tuples(siret)
    assert s[0] == "39939558100032, 34145938600320" and n[0] == "399395581, 341459386"
    assert pd.isna(s[1]) and pd.isna(n[2])


def test_person_similarity():
    assert compatible_initials("j p soyez", "jean paul soyez")
    assert score_pp("valter vifian", "vifian walter") >= 90


def test_subset_df_small_frame():
    chunks = parallel.subset_df(pd.DataFrame({"a": range(5)}), part=0.01)
    assert sum(len(m) for m in chunks.values()) == 5


def _participants(rows):
    cols = ["key_appln_nr_person", "docdb_family_id", "appln_auth", "type", "name_source", "name_corrected",
            "name_harmonized", "country_corrected", "siren", "id_paysage"]
    return pd.DataFrame(rows, columns=cols)


def test_entity_rules_airbus_and_st():
    d = _participants([
        ("EP1A   _1_1_0", 1, "EP", "pm", "Airbus Operations GmbH", "Airbus operations", "Airbus operations", "DE",
         "420916918", "V3mUC"),
        ("EP1A   _2_2_0", 1, "EP", "pm", "Airbus Operations SAS", "Airbus operations", "Airbus operations", "FR",
         "420916918", "V3mUC"),
        # CN: GmbH form not confirmed by the country (GB); family 2 only contains the Ltd
        ("CN2A   _3_1_0", 2, "CN", "pm", "AIRBUS OPERATIONS GMBH", "Airbus operations", "Airbus operations", "GB",
         "390688422", None),
        ("GB2A   _4_1_0", 2, "GB", "pm", "Airbus Operations Limited", "Airbus operations", "Airbus operations", "GB",
         "439695891", None),
        ("FR3A   _5_1_0", 3, "FR", "pm", "STMicroelectronics S.r.l.", "STMicroelectronics", "STMicroelectronics",
         "IT", "341459386", "K1Rjw"),
        ("US3A   _6_1_0", 3, "US", "pm", "STMicroelectronics (Croles 2) SAS", "STMicroelectronics",
         "STMicroelectronics", "FR", "504941337", None),
        ("US3A   _7_1_0", 3, "US", "pm", "STMicroelectronics, Inc.", "STMicroelectronics", "STMicroelectronics",
         "US", "341459386", "K1Rjw"),
        ("US3A   _8_1_0", 3, "US", "pm", "STMicroelectronics (Crolles 2) SAS; STMicroelectronics SA",
         "STMicroelectronics", "STMicroelectronics", "FR", "399395581,, 341459386", None),
    ])
    corrections, detail = entity_rules(d)
    by_key = detail.set_index("key_appln_nr_person")
    assert by_key.loc["EP1A   _1_1_0", "vals"].startswith("390688422|")
    assert "EP1A   _2_2_0" not in by_key.index  # already right
    assert by_key.loc["CN2A   _3_1_0", "vals"].startswith("439695891|")
    assert by_key.loc["FR3A   _5_1_0", "vals"].startswith("397544339|")
    assert by_key.loc["US3A   _6_1_0", "vals"] == "399395581|39939558100032|9ev7q||STMicroelectronics (Crolles 2) SAS"
    assert by_key.loc["US3A   _7_1_0", "cols"] == "siren|siret|id_paysage"
    assert "US3A   _8_1_0" not in by_key.index  # multiple siren: manual decision kept
    assert set(corrections.columns) >= {"isin", "cols", "vals"}
