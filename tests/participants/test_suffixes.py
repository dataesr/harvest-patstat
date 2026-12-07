import pandas as pd
import pytest

from patstat.participants.suffixes import cut, cut_decisions, is_acronym, known_names, register_key, split_name


@pytest.mark.parametrize("suffix, start, expected", [
    ("CEA", "Commissariat A L'Energie Atomique", True),
    ("ARMINES", "Association pour la Recherche et le Développement des Méthodes et Processus Industriels", True),
    ("SOFRADIR", "Société Française de Détecteurs Infrarouges", True),
    ("TBD", "Techni Brume Diffusion SARL", True),
    ("REG", "F", False),
    ("RAD", "BIO", False),
    ("SUD", "Universite Paris", False),
    ("DOWTY", "MESSIER-BUGATTI", False),
    ("LMY", "LEMOINE", False),
    ("ETIENNE", "ECOLE NATIONALE D'INGENIEUR DE SAINT", False),
    ("IFREMER", "Institut Français de Recherche pour l'Exploitation de la Mer", True),
    ("USP", "Universidade de São Paulo", True),
    ("C", "Truc", False),
])
def test_is_acronym(suffix, start, expected):
    assert is_acronym(suffix, start) is expected


def test_split_name():
    assert split_name("F-REG") == ("F-REG", "F", "REG", False)
    assert split_name("I - CES (INNOVATIVE COMPRESSION ENGINEERING SOLUTIONS)") == ("I - CES", "I", "CES", True)
    assert split_name("CNRS—DIRE")[3] and split_name("CNRS -DIRE")[3] and split_name("CNRS- DIRE")[3]
    assert split_name("Air-Liquide") is None
    assert split_name("ARKEMA FRANCE") is None


@pytest.mark.parametrize("name, known, expected", [
    # only the full name exists: kept, even if the suffix looks like an acronym
    ("ANIMAL CELL THERAPY - ACT", {"animal cell therapy act"}, False),
    ("F-REG", {"f reg"}, False),
    # only the start exists: cut behind a real separator, even without an acronym
    ("CNRS - DIRE", {"cnrs"}, True),
    ("UNIVERSITÉ CLAUDE BERNARD—LYON", {"universite claude bernard"}, True),
    # after a glued hyphen, the start proves nothing
    ("KUHN-AUDUREAU", {"kuhn"}, False),
    ("UNIVERSITE DE FRANCE-COMTE", {"universite de france"}, False),
    ("INRIA", set(), False),
    # start too short to count ("I", "ST" exist in Sirene)
    ("I - CES", {"i"}, False),
    ("ST - ERICSSON", {"st"}, False),
    # both or neither: acronym of the start
    ("BIO-RAD", {"bio rad", "bio"}, False),
    ("COMPAGNIE INDUSTRIELLE DES LASERS - CILAS", {"compagnie industrielle des lasers"}, True),
    ("INSTITUT NATIONAL DE LA SANTE ET DE LA RECHERCHE MEDICALE-INSERM", set(), True),
    ("Universite Paris - SUD", set(), False),
    ("Commissariat A L'Energie Atomique - CEA", set(), True),
    ("4P-PHARMA", set(), False),
    ("WABTEC HAUTS-DE-FRANCE", set(), False),
    # legal forms ignored for the lookup
    ("TECHNI BRUME DIFFUSION SARL - XYZ", {"techni brume diffusion"}, True),
    ("SAS PRU - ON", {"pru"}, False),
])
def test_cut(name, known, expected):
    assert cut(name, known) is expected


def test_known_names_sirene_and_paysage(tmp_path):
    sirene = tmp_path / "ul.parquet"
    pd.DataFrame({"siren": ["1", "2", "3", "4"],
                  "denominationUniteLegale": ["F-REG", "BATIROC", "SOCIÉTÉ ÉLECTRIQUE", None],
                  "denominationUsuelle1UniteLegale": [None, None, None, "BIO RAD"]}).to_parquet(sirene)
    names = ["F-REG", "BATIROC-PROTECT", "BIO-RAD", "Société Électrique - SE", "Universite Paris - SUD"]
    known = known_names(names, str(sirene), {"x": {"universite paris"}})
    assert {"f reg", "batiroc", "bio rad", "societe electrique", "universite paris"} <= known
    assert "f" not in known


def test_cut_decisions(tmp_path):
    sirene = tmp_path / "ul.parquet"
    pd.DataFrame({"siren": ["1"], "denominationUniteLegale": ["F-REG"],
                  "denominationUsuelle1UniteLegale": [None]}).to_parquet(sirene)
    d = cut_decisions(["F-REG", "Arkema", "INSTITUT NATIONAL DE RECHERCHE EN INFORMATIQUE ET EN AUTOMATIQUE - INRIA"],
                      str(sirene))
    assert d == {"F-REG": False,
                 "INSTITUT NATIONAL DE RECHERCHE EN INFORMATIQUE ET EN AUTOMATIQUE - INRIA": True}


def test_register_key():
    assert register_key("Société  Générale-SG") == "societe generale sg"
    assert register_key(None) == ""
