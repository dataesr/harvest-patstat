import numpy as np
import pandas as pd

from patstat.participants.propagation import apply_manual_empty


def _df(rows):
    """rows: (key, cluster_id, idref, manual_correction, ids_added)"""
    d = pd.DataFrame(rows, columns=["key_appln_nr_person", "cluster_id", "idref", "manual_correction", "ids_added"])
    d["ids_refused"] = ""
    return d


def test_manual_empty_idref_removed_from_the_cluster():
    d = _df([("k1", "c1", np.nan, "|name_corrected|idref|siren|", ""),
             ("k2", "c1", "idref1", "", "idref:family|"),      # added by p08c
             ("k3", "c1", "idref1", "", ""),                   # original
             ("k4", "c2", "idref2", "", "")])                  # other cluster: unchanged
    res, removed = apply_manual_empty(d)
    assert res["idref"].isna().tolist() == [True, True, True, False]
    assert res.loc[1, "ids_refused"] == "idref:manual_empty=idref1|"
    assert res.loc[1, "ids_added"] == ""
    assert removed["key_appln_nr_person"].tolist() == ["k2", "k3"]
    assert removed["origin"].tolist() == ["p08c", "original"]
    assert set(removed["column"]) == {"idref"}


def test_contradictory_corrections_nothing_changed():
    d = _df([("k1", "c1", np.nan, "|idref|", ""),
             ("k2", "c1", "idref1", "|idref|", ""),
             ("k3", "c1", "idref1", "", "idref:family|")])
    res, removed = apply_manual_empty(d)
    assert res["idref"].tolist()[1:] == ["idref1", "idref1"]
    assert removed.empty


def test_correction_without_idref_column_does_not_count():
    # the correction does not mention idref: an empty idref there is not a decision
    d = _df([("k1", "c1", np.nan, "|siren|", ""),
             ("k2", "c1", "idref1", "", "idref:family|")])
    res, removed = apply_manual_empty(d)
    assert res.loc[1, "idref"] == "idref1"
    assert removed.empty


def test_all_identifiers_and_siret_of_removed_siren():
    d = _df([("k1", "c1", np.nan, "|siren|id_paysage|", ""),
             ("k2", "c1", np.nan, "", "siren:family|"),
             ("k3", "c1", np.nan, "", "")])
    d["siren"] = [np.nan, "552100554", "552100554"]
    d["siret"] = [np.nan, "55210055400013", "12345678900011"]
    d["id_paysage"] = [np.nan, "aB12c", np.nan]
    d["ror"] = [np.nan, "03yrm5c26", np.nan]           # not emptied by the correction: kept
    res, removed = apply_manual_empty(d)
    assert res["siren"].isna().all() and res["id_paysage"].isna().all()
    assert pd.isna(res.loc[1, "siret"]) and res.loc[2, "siret"] == "12345678900011"
    assert res.loc[1, "ror"] == "03yrm5c26"
    assert res.loc[1, "ids_refused"] == "siren:manual_empty=552100554|id_paysage:manual_empty=aB12c|"
    assert sorted(removed["column"]) == ["id_paysage", "siren", "siren", "siret"]
    assert removed.loc[removed["column"] == "siret", "origin"].tolist() == ["p08c"]
