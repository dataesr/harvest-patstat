"""
Latin names rewritten in Cyrillic and then transliterated back (RU, UA, EA applications): phonetic key and grouping.
Fictitious names, except a few companies.
"""
import pandas as pd
import pytest

from patstat.participants.names import normalize_pm, normalize_pp
from patstat.participants.clustering import prepare, cluster
from patstat.participants.similarity import PHONETIC_GAP, PHONETIC_THRESHOLD, phonetic_score


@pytest.mark.parametrize("russian, latin", [
    ("SHNEJDER EHLEKTRIK EHNDJUSTRI SAS", "Schneider Electric Industries"),
    ("DZE GUDJEAR TAJR EHND RABBER KOMPANI", "The Goodyear Tire & Rubber Company"),
    ("MISHLEN RESHERSH EH TEKNIK S.A.", "Michelin Recherche et Technique SA"),
    ("KEHNON KABUSIKI KAJSJA", "Canon Kabushiki Kaisha"),
    ("ZHEMAL'TO SA", "Gemalto"),
    ("AKSENS", "Axens"),
    ("MERTS FARMA GMBKH UND KO. KGAA", "Merz Pharma GmbH & Co. KGaA"),
])
def test_phonetic_score_pm_matches(russian, latin):
    assert phonetic_score(normalize_pm(russian), normalize_pm(latin)) >= PHONETIC_THRESHOLD


@pytest.mark.parametrize("russian, latin", [
    ("IDEMIA Frans", "Oberthur Technologies"),           # assignment: other applicant
    ("INTERDIDZHITAL SE PEJTENT KHOLDINGZ", "Thomson Licensing"),
    ("RENO", "Renault"),                                  # key too short to conclude
])
def test_phonetic_score_pm_rejects(russian, latin):
    assert phonetic_score(normalize_pm(russian), normalize_pm(latin)) < PHONETIC_THRESHOLD


def test_phonetic_score_pp():
    assert phonetic_score(normalize_pp("ZHAN DJUPON"), normalize_pp("Jean Dupont"), pm=False) >= PHONETIC_THRESHOLD
    assert phonetic_score(normalize_pp("ZHAN DJUPON"), normalize_pp("Jacques Dupont"), pm=False) < PHONETIC_THRESHOLD


def _part(rows):
    cols = ["key_appln_nr_person", "docdb_family_id", "appln_auth", "type", "name_source"]
    # 5 items, + name_corrected (6), + siren (7)
    rows = [l + (l[4],) if len(l) == 5 else l for l in rows]
    rows = [l + (None,) if len(l) == 6 else l for l in rows]
    df = pd.DataFrame(rows, columns=cols + ["name_corrected", "siren"])
    parts = df["key_appln_nr_person"].str.rsplit("_", n=3)
    df["key_appln_nr"] = parts.str[0]
    df["person_id"] = parts.str[1]
    df["country_corrected"] = ""
    return df


def _clusters(rows):
    df = cluster(prepare(_part(rows))).set_index("key_appln_nr_person")
    return df["cluster_id"], df["merge_method"]


def test_phonetic_grouping_pm_and_pp():
    cl, method = _clusters([
        # family 1: applicant and inventor in FR and in RU
        ("FR1A   _1_1_0", "1", "FR", "pm", "SCHNEIDER ELECTRIC INDUSTRIES SAS"),
        ("FR1A   _2_0_1", "1", "FR", "pp", "DUPONT Jean"),
        ("RU1A   _3_1_0", "1", "RU", "pm", "SHNEJDER EHLEKTRIK EHNDJUSTRI SAS"),
        ("RU1A   _4_0_1", "1", "RU", "pp", "DJUPON ZHAN"),
        # family 2: in RU, another applicant than in the other offices (assignment) -> stays apart
        ("FR2A   _5_1_0", "2", "FR", "pm", "OBERTHUR TECHNOLOGIES"),
        ("RU2A   _6_1_0", "2", "RU", "pm", "IDEMIA FRANS"),
    ])
    assert cl["RU1A   _3_1_0"] == cl["FR1A   _1_1_0"] and "phonetic" in method["RU1A   _3_1_0"]
    assert cl["RU1A   _4_0_1"] == cl["FR1A   _2_0_1"]
    assert cl["RU2A   _6_1_0"] != cl["FR2A   _5_1_0"]


def test_phonetic_grouping_candidates_too_close():
    # two Latin co-applicants equally close to the Russian name: no merge (gap to the second < PHONETIC_GAP)
    assert PHONETIC_GAP > 0
    cl, _ = _clusters([
        ("FR3A   _7_1_0", "3", "FR", "pm", "SCHLUMBERGER TECHNOLOGY"),
        ("FR3A   _8_2_0", "3", "FR", "pm", "SCHLUMBERGER TECHNOLOGIES"),
        ("RU3A   _9_1_0", "3", "RU", "pm", "SHLYUMBERZHE TEKNOLODZHI KORP"),
    ])
    assert cl["RU3A   _9_1_0"] not in {cl["FR3A   _7_1_0"], cl["FR3A   _8_2_0"]}


def test_phonetic_grouping_by_source_name():
    # Latin name corrected to that of the successor: the phonetic key also compares the original name
    cl, method = _clusters([
        ("FR4A   _10_1_0", "4", "FR", "pm", "TURBOMECA", "Safran Helicopter Engines"),
        ("RU4A   _11_1_0", "4", "RU", "pm", "TURBOMEKA"),
    ])
    assert cl["RU4A   _11_1_0"] == cl["FR4A   _10_1_0"] and "phonetic" in method["RU4A   _11_1_0"]


def test_tie_broken_by_identifier():
    # two equally close Latin co-applicants: only the one with the siren of the Russian name is kept
    cl, method = _clusters([
        ("FR5A   _12_1_0", "5", "FR", "pm", "SCHLUMBERGER TECHNOLOGY", "SCHLUMBERGER TECHNOLOGY", "111111111"),
        ("FR5A   _13_2_0", "5", "FR", "pm", "SCHLUMBERGER TECHNOLOGIES", "SCHLUMBERGER TECHNOLOGIES", "222222222"),
        ("RU5A   _14_1_0", "5", "RU", "pm", "SHLYUMBERZHE TEKNOLODZHI KORP", "SHLYUMBERZHE TEKNOLODZHI KORP",
         "111111111"),
    ])
    assert cl["RU5A   _14_1_0"] == cl["FR5A   _12_1_0"] != cl["FR5A   _13_2_0"]
    assert "phonetic_ids" in method["RU5A   _14_1_0"]


def test_tie_broken_same_split_organization():
    # Turbomeca split into two Latin clusters (two applicants of the same US application) with the same siren:
    # the Russian name joins the largest one
    cl, method = _clusters([
        ("FR6A   _15_1_0", "6", "FR", "pm", "TURBOMECA", "Safran Helicopter Engines", "333333333"),
        ("US6A   _16_1_0", "6", "US", "pm", "SAFRAN HELICOPTER ENGINES", "Safran Helicopter Engines", "333333333"),
        ("US6A   _17_2_0", "6", "US", "pm", "TURBOMECA", "TURBOMECA", "333333333"),
        ("RU6A   _18_1_0", "6", "RU", "pm", "TURBOMEKA"),
    ])
    assert cl["US6A   _16_1_0"] != cl["US6A   _17_2_0"]
    assert cl["RU6A   _18_1_0"] == cl["FR6A   _15_1_0"] == cl["US6A   _16_1_0"]
    assert "phonetic_ids" in method["RU6A   _18_1_0"]


def test_tie_without_common_identifier():
    # candidates with different siren, Russian name without siren: not attached
    cl, _ = _clusters([
        ("FR7A   _19_1_0", "7", "FR", "pm", "SCHLUMBERGER TECHNOLOGY", "SCHLUMBERGER TECHNOLOGY", "111111111"),
        ("FR7A   _20_2_0", "7", "FR", "pm", "SCHLUMBERGER TECHNOLOGIES", "SCHLUMBERGER TECHNOLOGIES", "222222222"),
        ("RU7A   _21_1_0", "7", "RU", "pm", "SHLYUMBERZHE TEKNOLODZHI KORP"),
    ])
    assert cl["RU7A   _21_1_0"] not in {cl["FR7A   _19_1_0"], cl["FR7A   _20_2_0"]}
