"""Quality checks of the datasets (scripts/check_datasets.py) on small synthetic files."""
import importlib.util
import os

import pytest

_PATH = os.path.join(os.path.dirname(__file__), "..", "scripts", "check_datasets.py")
_spec = importlib.util.spec_from_file_location("check_datasets", _PATH)
cd = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(cd)

PATENT = ["appln_id|appln_auth|appln_nr|appln_kind|receiving_office|appln_filing_date|appln_filing_year|"
          "docdb_family_id|key_appln_nr|granted|appln_title|appln_abstract",
          "1|FR|100|A |FR|2020-01-02|2020|10|FR100A FR|N|title|abstract",
          "2|FR|200|A |FR|2021-03-04|2021|20|FR200A FR|Y|title|abstract"]
FAMILIES = ["docdb_family_id|inpadoc_family_id|is_granted|date_first_granted|patents_count|title_default|"
            "abstract_default",
            "10|110|0||1|t|a",
            "20|120|1|2022-01-01|1|t|a"]
PART = ["key_appln_nr_person|key_appln_nr|person_id|docdb_family_id|type|country_corrected|siren|siret|id_paysage|"
        "idref|ror|grid|sexe|id_personne",
        "FR100A FR_5_1_0|FR100A FR|5|10|pm|FR|552100554|55210055400013||||||FR100A FR_5_1_0",
        "FR200A FR_6_0_1|FR200A FR|6|20|pp|FR|||||||M|FR200A FR_6_0_1"]


def _write(folder, name, lines):
    with open(os.path.join(folder, name), "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")


@pytest.fixture
def folder(tmp_path):
    _write(tmp_path, "patent.csv", PATENT)
    _write(tmp_path, "families.csv", FAMILIES)
    _write(tmp_path, "part_p08.csv", PART)
    return tmp_path


def _problems(capsys):
    out = capsys.readouterr().out
    return out[out.index("== problems"):]


def test_correct_dataset(folder, capsys):
    assert cd.main([str(folder)]) == 0
    assert "[ERROR]" not in _problems(capsys)


def test_duplicated_key_and_missing_family(folder, capsys):
    _write(folder, "patent.csv", PATENT + ["3|FR|200|A |FR|2021-03-04|2021|30|FR200A FR|N|t|r"])
    assert cd.main([str(folder)]) == 1
    pb = _problems(capsys)
    assert "duplicated key key_appln_nr: 1" in pb
    assert "patent.csv: docdb_family_id absent from families.csv: 1" in pb


def test_formats_values_and_dates(folder, capsys):
    _write(folder, "part_p08.csv", PART + [
        "FR100A FR_7_2_0|FR100A FR|7|10|xx|ZZ|123456789,, 552100554||||||nan|FR100A FR_7_2_0",
        "FR200A FR_8_2_0|FR999A FR|8|20|pm|FR|||||||F|FR200A FR_8_2_0"])
    _write(folder, "families.csv", FAMILIES + ["30|130|1|2022-13-01|0|t|a"])
    assert cd.main([str(folder)]) == 1
    pb = _problems(capsys)
    assert "type: value outside ['pm', 'pp']: 1" in pb
    assert "country_corrected: not an ISO alpha-2 code: 1" in pb
    assert "siren: several values" in pb
    assert "siren: wrong check digit (Luhn): 1" in pb
    assert "sexe: 'nan'/'None' written as text: 1" in pb
    assert "sexe filled for a legal person (pm): 1" in pb
    assert "key_appln_nr_person = key_appln_nr_person_id_...: 1" in pb
    assert "part_p08.csv: key_appln_nr absent from patent.csv: 1" in pb
    assert "date_first_granted: invalid date: 1" in pb
    assert "no patent, utility model or design in the family: 1" in pb


def test_compare_with_previous_run(folder, tmp_path, capsys):
    summary = str(tmp_path / "summary.json")
    cd.main([str(folder), "--save", summary])
    _write(folder, "patent.csv", PATENT[:2])
    cd.main([str(folder), "--compare", summary])
    assert "rows 2 -> 1 (-50.00 %)" in _problems(capsys)
