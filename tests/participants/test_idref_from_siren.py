import numpy as np
import pandas as pd

from patstat.participants.propagation import DISTINCTIVE_WORD_THRESHOLD, _idref_by_siren


def _dpm(rows, extra_names=()):
    """rows: (siren, global_key, idref, ids_added); extra_names: names without siren (word frequencies)"""
    rows = list(rows) + [(np.nan, n, np.nan, "") for n in extra_names]
    d = pd.DataFrame(rows, columns=["siren", "global_key", "idref", "ids_added"])
    d["ids_refused"] = ""
    d["manual_correction"] = ""
    return d


def _run(d):
    return _idref_by_siren(d, pd.Series(True, index=d.index))


def test_idref_added_by_p08c_not_passed_on():
    # chain: the idref of BASF that arrived by name on a row with the Saint-Gobain siren does not pass to the siren
    d = _dpm([("998269211", "saint gobain glass", "idref031540678", "idref:name|"),
              ("998269211", "saint gobain glass", np.nan, "")])
    res, conflicts = _run(d)
    assert pd.isna(res.loc[1, "idref"])
    assert res.loc[1, "ids_refused"] == "idref:siren_chain=idref031540678|"
    assert conflicts.empty


def test_compatible_name_or_not():
    d = _dpm([("111111111", "alpha technologies", "idref1", ""),
              ("111111111", "alpha", np.nan, ""),              # common distinctive word: receives
              ("111111111", "alpha technologies", np.nan, ""),  # same name: receives
              ("111111111", "beta optics", np.nan, "")])        # no common word: refused
    res, _ = _run(d)
    assert res["idref"].tolist()[:3] == ["idref1"] * 3
    assert res.loc[1, "ids_added"] == "idref:siren|"
    assert pd.isna(res.loc[3, "idref"]) and res.loc[3, "ids_refused"] == "idref:siren_name=idref1|"


def test_generic_word_not_enough():
    generic = [f"national societe{i}" for i in range(DISTINCTIVE_WORD_THRESHOLD + 1)]
    d = _dpm([("180006025", "centre national recherche scientifique", "idref2", ""),
              ("180006025", "national university singapore", np.nan, "")], extra_names=generic)
    res, _ = _run(d)
    assert pd.isna(res.loc[1, "idref"]) and res.loc[1, "ids_refused"] == "idref:siren_name=idref2|"


def test_several_original_idref_conflict_without_carry_over():
    d = _dpm([("222222222", "gamma", "idref3", ""), ("222222222", "gamma", "idref4", ""),
              ("222222222", "gamma", np.nan, "")])
    res, conflicts = _run(d)
    assert pd.isna(res.loc[2, "idref"]) and res.loc[2, "ids_refused"] == ""
    assert set(conflicts["value"]) == {"idref3", "idref4"}
