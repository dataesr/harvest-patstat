import pandas as pd

from patstat.participants.clustering import prepare


def _part(rows):
    cols = ["key_appln_nr_person", "docdb_family_id", "appln_auth", "type", "name_source", "name_corrected"]
    df = pd.DataFrame(rows, columns=cols)
    df["key_appln_nr"] = df["key_appln_nr_person"].str.rsplit("_", n=3).str[0]
    df["person_id"] = df["key_appln_nr_person"].str.rsplit("_", n=3).str[1]
    df["siren"] = None
    df["country_corrected"] = ""
    return df


def test_transcribed_cn_name_taken_by_rank_consistent():
    d = _part([
        # family 1: CN and FR, two inventors on each side, transcribed CN names
        ("CN1A   _1_0_1", "1", "CN", "pp", "LUOWEN DEBO", "Robert Lebon"),
        ("CN1A   _2_0_2", "1", "CN", "pp", "MALI ANNA", "Marie Anne"),
        ("FR1A   _3_0_1", "1", "FR", "pp", "LEBON Robert", "Robert Lebon"),
        ("FR1A   _4_0_2", "1", "FR", "pp", "ANNE Marie", "Marie Anne"),
        # family 2: different number of inventors between CN and WO -> stays inconsistent
        ("CN2A   _5_0_1", "2", "CN", "pp", "BEINA DE", "Bernard Duval"),
        ("WO2A   _6_0_1", "2", "WO", "pp", "DUVAL Bernard", "Bernard Duval"),
        ("WO2A   _7_0_2", "2", "WO", "pp", "PETIT Luc", "Luc Petit"),
        # family 3: different rank -> stays inconsistent; rule limited to CN applications (US stays inconsistent)
        ("CN3A   _8_0_1", "3", "CN", "pp", "XIAO MING", "Paul Girard"),
        ("CN3A   _9_0_2", "3", "CN", "pp", "WANG LI", "Jean Roux"),
        ("EP3A   _10_0_1", "3", "EP", "pp", "ROUX Jean", "Jean Roux"),
        ("EP3A   _11_0_2", "3", "EP", "pp", "GIRARD Paul", "Paul Girard"),
        ("US3A   _12_0_1", "3", "US", "pp", "SMITH John", "Jean Roux"),
        ("US3A   _13_0_2", "3", "US", "pp", "DOE Jane", "Paul Girard"),
    ])
    res = prepare(d).set_index("key_appln_nr_person")["consistent"]
    assert res["CN1A   _1_0_1"] and res["CN1A   _2_0_2"]
    assert not res["CN2A   _5_0_1"]
    assert not res["CN3A   _8_0_1"] and not res["CN3A   _9_0_2"]
    assert not res["US3A   _12_0_1"] and not res["US3A   _13_0_2"]
    assert res["FR1A   _3_0_1"] and res["EP3A   _10_0_1"]
