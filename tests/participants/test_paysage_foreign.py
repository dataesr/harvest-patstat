import json

import pandas as pd

from patstat.participants.paysage import RE_FINAL_COUNTRY, foreign_usual_names, load_paysage, name_foreign_structures
from patstat.participants.propagation import propagate_global


def _record(id_, usual, iso3, official=None, others=(), ror=None, category=None):
    return {"id": id_, "displayName": usual, "currentLocalisation": {"iso3": iso3},
            "category": {"usualNameFr": category},
            "currentName": {"usualName": usual, "officialName": official, "otherNames": list(others)},
            "identifiers": [{"type": "ror", "value": ror, "active": True}] if ror else []}


def _dump(tmp_path):
    records = [
        _record("bJg4a", "Conseil national de la recherche", "ITA", "Consiglio nazionale delle Ricerche",
                ror="04zaypm56"),
        _record("8k2q2", "Framatome", "FRA", others=["Areva NP"]),
        _record("5sb3z", "Pfizer (United Kingdom)", "GBR", others=["Pfizer Limited"], category="Entreprise (ROR)"),
        _record("x1", "Centre aérospatial allemand (DLR)", "DEU"),
        _record("x2", "Universität Wien (Austria)", "AUT"),
    ]
    path = tmp_path / "dump_paysage.txt"
    path.write_text("\n".join(json.dumps(r) for r in records))
    return str(path)


def test_load_paysage_other_names_and_country(tmp_path):
    p = load_paysage(_dump(tmp_path))
    framatome = p.loc[p["id_paysage"] == "8k2q2"].set_index("paysage_name")
    assert not framatome.loc["Framatome", "other_name"] and framatome.loc["Areva NP", "other_name"]
    assert set(p.loc[p["id_paysage"] == "bJg4a", "country"]) == {"IT"}
    # first row of each structure: a main name
    assert not p.drop_duplicates("id_paysage")["other_name"].any()


def test_foreign_usual_names(tmp_path):
    names = foreign_usual_names(_dump(tmp_path))
    # companies excluded (Pfizer); country parenthesis removed
    assert names == {"bJg4a": "Conseil national de la recherche", "x1": "Centre aérospatial allemand (DLR)",
                     "x2": "Universität Wien"}
    assert RE_FINAL_COUNTRY.sub("", "Kokusai (system)") == "Kokusai (system)"


def test_name_foreign_structures():
    df = pd.DataFrame({"type": ["pm", "pm", "pm", "pp"],
                       "id_paysage": ["bJg4a", "bJg4a", "8k2q2", "bJg4a"],
                       "name_harmonized": ["Consiglio Nazionale delle Ricerche", "Conseil national de la recherche",
                                           "Framatome", "Rossi Mario"]})
    df = name_foreign_structures(df, {"bJg4a": "Conseil national de la recherche"})
    assert df["name_harmonized"].tolist() == ["Conseil national de la recherche"] * 2 + ["Framatome", "Rossi Mario"]


def _participants(names, countries):
    n = len(names)
    empty = [None] * n
    df = pd.DataFrame({"type": ["pm"] * n, "name_harmonized": names, "country_corrected": countries,
                       "cluster_id": [f"c{i}" for i in range(n)], "consistent": [True] * n,
                       "name_to_check": [False] * n, "manual_correction": [""] * n,
                       "ids_added": [""] * n, "ids_refused": [""] * n})
    # columns read as text (dtype=str) in p08c
    for col in ["siren", "id_paysage", "idref", "ror", "grid", "category_libelle", "esri"]:
        df[col] = pd.Series(empty, dtype=object)
    return df


def test_other_names_only_in_the_country_of_the_structure(tmp_path):
    paysage = load_paysage(_dump(tmp_path))
    df = _participants(["Areva NP", "Areva NP", "Pfizer Limited", "Consiglio Nazionale delle Ricerche"],
                       ["FR", "DE", "US", "IT"])
    df, _ = propagate_global(df, paysage)
    # Areva NP in France -> Framatome; in Germany: no; "Pfizer Limited" in the United States: no (GBR record)
    assert df["id_paysage"].iloc[0] == "8k2q2" and df["id_paysage"].iloc[1:3].isna().all()
    assert "id_paysage:paysage_other_name" in df["ids_added"].iloc[0]
    # main (official) name: no country condition, identifiers of the record taken
    assert df["id_paysage"].iloc[3] == "bJg4a" and df["ror"].iloc[3] == "04zaypm56"
