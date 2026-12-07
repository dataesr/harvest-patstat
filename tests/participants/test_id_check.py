"""Check of the original siren and id_paysage (Paysage and Sirene names)."""
from collections import Counter

import pandas as pd

from patstat.participants.id_check import check_identifiers, compatible, references
from patstat.participants.names import normalize_pm

N = normalize_pm
FREQ = Counter({"gobain": 64, "safran": 76, "universite": 446, "france": 862, "paris": 97, "systems": 250})


def refs(*names):
    return {N(n) for n in names}


def test_incompatible_names_refused():
    assert compatible(N("Bostik SA"), refs("Centre national de la recherche scientifique", "CNRS"), FREQ) is False
    assert compatible(N("Université de Liège"), refs("Université de Lille"), FREQ) is False
    assert compatible(N("General Electric"), refs("Snecma", "Safran Aircraft Engines"), FREQ) is False


def test_compatible_names_accepted():
    assert compatible(N("CNRS"), refs("Centre national de la recherche scientifique", "CNRS"), FREQ)
    assert compatible(N("Saint-Gobain Glass France"), refs("Saint-Gobain"), FREQ)
    assert compatible(N("Turbomeka"), refs("Turbomeca"), FREQ)
    assert compatible(N("AirbusGroup"), refs("Airbus"), FREQ)
    assert compatible(N("Université Paris Sud"), refs("Université Paris XI Paris Sud"), FREQ)
    assert compatible(N("S B Ingenierie"), refs("SB Ingenierie"), FREQ)


def test_no_reference_no_judgement():
    assert compatible(N("Bostik"), set(), FREQ) is None


def test_check_identifiers():
    df = pd.DataFrame({
        "type": ["pm", "pm", "pm", "pm", "pp"],
        "name_corrected": ["Bostik SA", "CNRS", "Bostik SA", "Inconnu SAS", "Bostik SA"],
        "id_paysage": ["n2X5f", "n2X5f", "n2X5f", "zzzzz", "n2X5f"],
        "siren": ["180089013", "180089013", None, None, None],
        "siret": ["18008901300012", None, None, None, None],
        "manual_correction": ["", "", "|id_paysage|", "", ""],
    })
    denominations = pd.DataFrame({"siren": ["180089013"],
                                  "denomination": ["CENTRE NATIONAL DE LA RECHERCHE SCIENTIFIQUE"]})
    rp, rs = references({"n2X5f": refs("Centre national de la recherche scientifique", "CNRS")},
                        {"n2X5f": "180089013"}, denominations)
    out = check_identifiers(df.copy(), rp, rs)
    # row 0: Bostik with the identifier and the siren of the CNRS -> refused, siret of the same siren removed
    assert pd.isna(out.loc[0, "id_paysage"]) and pd.isna(out.loc[0, "siren"]) and pd.isna(out.loc[0, "siret"])
    assert "siren:name=180089013|" in out.loc[0, "ids_refused"]
    assert "id_paysage:name=n2X5f|" in out.loc[0, "ids_refused"]
    assert out.loc[1, "id_paysage"] == "n2X5f" and out.loc[1, "siren"] == "180089013"   # compatible name
    assert out.loc[2, "id_paysage"] == "n2X5f"   # manual correction: never refused
    assert out.loc[3, "id_paysage"] == "zzzzz"   # identifier without a reference name: kept
    assert out.loc[4, "id_paysage"] == "n2X5f"   # natural person: not checked
