"""
Participants chain p05 -> p08c on the synthetic dataset (generate.py), run in a subprocess: the patstat modules
read MOUNTED_VOLUME_TEST at import time, they must not inherit the state of the other tests.
"""
import os
import subprocess
import sys

import pandas as pd
import pytest

HERE = os.path.dirname(os.path.abspath(__file__))


@pytest.fixture(scope="module")
def outputs(tmp_path_factory):
    root = tmp_path_factory.mktemp("dataset")
    res = subprocess.run([sys.executable, "-W", "ignore", os.path.join(HERE, "run.py"), str(root)],
                         capture_output=True, text=True, timeout=600)
    assert res.returncode == 0, res.stdout[-3000:] + res.stderr[-3000:]
    data_dir = root / "data"
    read = lambda name: pd.read_csv(data_dir / name, sep="|", dtype=str)
    return {"log": res.stdout, "p05": read("part_init_p05_avant_harmonisation.csv"),
            "p08": read("part_p08_avant_harmonisation.csv"),
            "harmonized": read("part_p08_harmonise_complet.csv"), "output": read("part_p08_harmonise.csv"),
            "published": read("part_p08.csv"), "init": read("part_init_p05.csv"),
            "new": read("IdRef_nouveaux.csv")}


def _row(df, auth, source_name):
    rows = df.loc[(df["appln_auth"] == auth) & (df["name_source"] == source_name)]
    assert len(rows) == 1, (auth, source_name, len(rows))
    return rows.iloc[0]


def test_no_network_call(outputs):
    assert "intercepted network calls: 0" in outputs["log"]


def test_p05_shifted_names_and_old_name(outputs):
    assert "history: 2 corrected names and 3 former cluster names" in outputs["log"]
    p05 = outputs["p05"]
    # US: the inventor order differs, each keeps their own name (not the co-inventor's)
    assert _row(p05, "US", "MARTIN PAUL")["name_corrected"] != "Jean Dupont"
    # F3: old_name of the co-inventor emptied, the other co-inventor's kept
    assert pd.isna(_row(p05, "FR", "GARCIA Luis")["old_name"])
    assert _row(p05, "FR", "BERNARD Sophie")["old_name"] == "Sophie Bernard"


def test_p05_natural_person_applicant_untouched(outputs):
    # corrected name equal to the applicant (invt_seq_nr = 0): case kept by remove_shifted_names
    assert _row(outputs["p05"], "EP", "MOREAU Claire")["name_corrected"] == "Luc Petit"


def test_p06_sex(outputs):
    h = outputs["harmonized"]
    assert _row(h, "FR", "BERNARD Sophie")["sexe"] == "F"
    assert _row(h, "FR", "MARTIN Paul")["sexe"] == "M"


def test_p06b_idref_and_second_pass(outputs):
    assert "p06b first pass: errors by type {'ReadTimeout': 1}" in outputs["log"]
    assert "p06b second pass: 1 names" in outputs["log"]
    new = outputs["new"]
    assert set(new["idref"]) == {"idref900000011"} and set(new["preuve"]) == {"deposant"}
    # record without proof (art historian): no idref
    assert pd.isna(_row(outputs["harmonized"], "FR", "LEROY Emma")["idref"])


def test_p07b_siren_inpi(outputs):
    assert _row(outputs["p08"], "FR", "BETA INDUSTRIE")["siren"] == "900000027"


def test_p07b_no_siren_through_empty_name(outputs):
    # two applicants without corrected name in the same family: the empty key does not link their sirens
    assert pd.isna(_row(outputs["p08"], "FR", "EPSILON CONSEIL")["siren"])


def test_p08c_manual_correction_and_paysage(outputs):
    h = outputs["harmonized"]
    assert pd.isna(_row(h, "FR", "ROUX Marc")["idref"]) and pd.isna(_row(h, "EP", "Roux, Marc")["idref"])
    assert "Paysage successions: 1 groups" in outputs["log"]
    # same applicant in the three applications of F1: a single harmonized name
    f1 = h.loc[h["docdb_family_id"] == "900001"]
    assert f1.loc[f1["type"] == "pm", "name_harmonized"].nunique() == 1


def test_p08c_idref_from_siren(outputs):
    h = outputs["harmonized"]
    assert "siren -> idref: 1 rows filled; refused: 1 idref added by p08c" in outputs["log"]
    # same siren and a shared distinctive word ("omicron"): the original idref is carried over
    omicron = _row(h, "EP", "Omicron Laboratories")
    assert omicron["idref"] == "idref900000081" and "idref:siren" in omicron["ids_added"]
    # B: siren wrongly carried by an unrelated name -> refused and traced
    sigma = _row(h, "EP", "SIGMA PHARMA LTD")
    assert pd.isna(sigma["idref"]) and sigma["ids_refused"] == "idref:siren_name=idref900000081|"
    # A: Kappa's idref is on this siren only through the family (added by p08c) -> not passed on to Zeta
    assert _row(h, "US", "KAPPA ROBOTICS")["ids_added"].startswith("idref:family|")
    zeta = _row(h, "FR", "ZETA MOTORS")
    assert pd.isna(zeta["idref"]) and zeta["ids_refused"] == "idref:siren_chain=idref900000101|"


def test_p08c_category_and_esri(outputs):
    h = outputs["harmonized"]
    assert "5b: category (category_libelle), esri, ror, grid and identifiers per cluster" in outputs["log"]
    pp = h.loc[h["type"] == "pp"]
    assert (pp["category_libelle"] == "Personne physique").all() and (pp["esri"] == "AUTRE").all()
    pm = h.loc[h["type"] == "pm"]
    assert pm["category_libelle"].notna().all() and pm["esri"].notna().all()
    # new company without category: "Personne morale" / AUTRE
    assert _row(h, "FR", "EPSILON CONSEIL")[["category_libelle", "esri"]].tolist() == ["Personne morale", "AUTRE"]
    # university: esri derived from the category
    assert _row(h, "FR", "UNIVERSITE DE TESTVILLE")[["category_libelle", "esri"]].tolist() == ["Université", "ESRI"]


def test_p08c_output_in_p08_format(outputs):
    """part_p08_harmonise.csv: columns of part_p08_dwnld.csv, corrected names = harmonized names"""
    s, h = outputs["output"], outputs["harmonized"]
    assert list(s.columns) == list(outputs["p08"].columns)
    expected = h["name_harmonized"].fillna(h["name_corrected"])
    assert s["name_corrected"].fillna("").tolist() == expected.fillna("").tolist()
    assert s["name_corrige"].fillna("").tolist() == expected.fillna("").tolist()


def test_p08b_publication(outputs):
    """correctp08b: part_p08.csv = harmonized output; part_init_p05.csv takes over the harmonized names"""
    pd.testing.assert_frame_equal(outputs["published"], outputs["output"])
    init, before, s = outputs["init"], outputs["p05"], outputs["output"]
    assert len(init) == len(before.drop_duplicates())
    ref = s.drop_duplicates("key_appln_nr_person").set_index("key_appln_nr_person")
    common = init.loc[init["key_appln_nr_person"].isin(ref.index)]
    assert len(common) > 0
    for col in ["name_corrected", "type", "idref", "siren"]:
        expected = common["key_appln_nr_person"].map(ref[col]).fillna("")
        assert (common[col].fillna("") == expected).all(), col
