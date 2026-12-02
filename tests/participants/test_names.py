import pandas as pd
import pytest

from patstat import text_functions as tf
from patstat.participants import names


@pytest.mark.parametrize("name, expected", [
    ("Airbus Operations S.A.S.", "airbus operations"),
    ("AIRBUS OPERATIONS (S.A.S.)", "airbus operations"),
    ("Airbus Operations GmbH", "airbus operations"),
    ("STMicroelectronics S.r.l.", "stmicroelectronics"),
    ("STMicroelectronics S R L", "stmicroelectronics"),
    ("Commissariat à l'Énergie Atomique et aux Énergies Alternatives",
     "commissariat energie atomique aux energies alternatives"),
    ("JÃ©RÃ´ME SA", "jerome"),
])
def test_normalize_pm(name, expected):
    assert names.normalize_pm(name) == expected


@pytest.mark.parametrize("a, b", [
    ("Soyez, Jean Paul", "Jean Paul SOYEZ"),
    ("Prof. Dr Heinrich Kappert", "Kappert Heinrich"),
    ("Schäuble Wolfgang", "Schaeuble Wolfgang"),
])
def test_normalize_pp_order_titles_umlauts(a, b):
    assert names.normalize_pp(a) == names.normalize_pp(b)


def test_normalize_pp_removes_address():
    assert names.normalize_pp("Dupont Marie c/o Thales") == "dupont marie"


@pytest.mark.parametrize("name", ["Dr Marie-Hélène Dupont", "STMICROELECTRONICS (CROLLES 2) SAS", "L'Oréal, S.A.",
                                 "  José   María  ", "Mme Jeanne 1) Durand", ""])
def test_clean_same_as_get_clean_name(name):
    patterns = ["^dr ", "^mme ", " mme ", r"\d\)"]
    assert names.clean(name, patterns) == tf.get_clean_name(name, list_pattern_to_remove=patterns)


def test_remove_titles_keeps_spelling():
    assert names.remove_titles("Prof. Dr. Heinrich Kappert") == "Heinrich Kappert"


def test_initials_and_multi_names():
    assert names.initials("Jean Paul Soyez") == ["J", "P", "S"]
    assert names.has_initials("j p soyez") and not names.has_initials("jean soyez")
    assert names.is_multi_name("Dupont, Marie, Durand, Paul") and not names.is_multi_name("Dupont, Marie")


def test_legal_forms_of_name():
    assert names.legal_forms_of_name("Airbus Operations S.A.S.") == ["sas"]
    assert names.legal_forms_of_name("STMicroelectronics International N.V.") == ["nv"]


def test_levenshtein_keys():
    assert names.ascii_lowercase("Société Générale") == "societe generale"
    assert names.ascii_letters("S.A. Total-Énergies") == "satotalenergies"


def test_is_multiple_and_non_latin():
    assert names.is_multiple("399395581,, 341459386") and not names.is_multiple("399395581")
    assert names.is_non_latin("华为技术有限公司") and not names.is_non_latin("Hôpital Saint-Joseph")


def test_literal_and_regex_replacements():
    table = pd.DataFrame({"order": [10, 20, 30], "pattern": ["D\\x92EVIAN", r"\[FR\]|\(FR\)", "\\\\n"],
                          "replacement": ["D'EVIAN", "", ""], "regex": [False, True, False]})
    series = pd.Series(["EAUX MINERALES D\x92EVIAN", "Thales [FR]", "Nom\\n"])
    assert names.apply_replacements(series, table).tolist() == ["EAUX MINERALES D'EVIAN", "Thales ", "Nom"]


def test_replacement_table_loaded_in_order():
    table = names.load_replacements()
    assert len(table) > 100
    assert table["order"].is_monotonic_increasing
    series = pd.Series(["TÃ\x9cRKE, Thomas", "HÃ\x89LÈNE", "B<>COM", "STMICROELECTRONICS•"])
    res = names.apply_replacements(series, table).tolist()
    assert res[0] == "TÜRKE, Thomas" and res[1] == "HÉLÈNE" and res[3] == "STMICROELECTRONICS"
