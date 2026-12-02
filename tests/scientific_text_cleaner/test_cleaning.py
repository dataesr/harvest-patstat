import pandas as pd
import pytest

from scientific_text_cleaner import clean_text, clean, clean_column
from scientific_text_cleaner.chemistry import formulas_to_subscripts
from scientific_text_cleaner.typography import dashes


@pytest.mark.parametrize("raw, expected", [
    # v1 bugs found on fall2025
    ("24.7% Record Efficiency HIT Solar Cell on Thin Silicon Wafer",
     "24.7% Record Efficiency HIT Solar Cell on Thin Silicon Wafer"),
    ("Endocrine Regulation by PPARα-Mediated Induction", "Endocrine Regulation by PPARα-Mediated Induction"),
    ("A 6-nW 0.0013-mm² ILO Bandpass Filter", "A 6-nW 0.0013-mm² ILO Bandpass Filter"),
    ("as a â€œsafety switchâ€\x9d to limit", "as a “safety switch” to limit"),
    ("Dynamic Thermal Modeling of Voltage<?Pub _newline ?>Divider", "Dynamic Thermal Modeling of Voltage Divider"),
    ('methods for<mml:math xmlns:mml="http://www.w3.org/1998/Math/MathML"><mml:msub><mml:mi>ℓ</mml:mi>'
     '<mml:mn>1</mml:mn></mml:msub></mml:math>-constrained', "methods for ℓ₁-constrained"),
    ("Continuous-Time&amp;lt;tex&amp;gt;$SigmaDelta$&amp;lt;/tex&amp;gt;Modulators", "Continuous-Time ΣΔ Modulators"),
    ("A Continuous-Time&amp;gt;tex&amp;lt;$Sigma Delta $&amp;gt;/tex&amp;lt;Modulator", "A Continuous-Time ΣΔ Modulator"),
    ("A 128$\\,\\times$128 1.5% Contrast", "A 128×128 1.5% Contrast"),
    # markup -> Unicode, without HTML tags
    ("Heparin and <i>N</i>,<i>N</i>,<i>N</i>-Trimethyl Chitosan", "Heparin and N,N,N-Trimethyl Chitosan"),
    ("{Sn[Zn<sub>4</sub>Sn<sub>4</sub>S<sub>17</sub>]}<sup>6−</sup> clusters", "{Sn[Zn₄Sn₄S₁₇]}⁶⁻ clusters"),
    ("Lotion 5% (Ulesfia<sup>TM</sup>)", "Lotion 5% (Ulesfia™)"),
    ("In&lt;inf&gt;2&lt;/inf&gt;S&lt;inf&gt;3&lt;/inf&gt; films", "In₂S₃ films"),
    ("an AMPK activator <eq.metformin or troglizazone>.", "an AMPK activator <eq.metformin or troglizazone>."),
])
def test_titles(raw, expected):
    assert clean(raw, "title") == expected


@pytest.mark.parametrize("raw, language, expected", [
    ("PROCEDE UTILISANT DES MESURES DE PUISSANCES POUR DETERMINER DES DONNEES DE POSITIONNEMENT ENTRE DEUX CORPS",
     "fr", "Procédé utilisant des mesures de puissances pour déterminer des données de positionnement entre deux corps"),
    ("UTILISATION DE L'ARN INTERFERENT POUR TRAITER LA MALADIE DE PARKINSON", "fr",
     "Utilisation de l'ARN interférent pour traiter la maladie de Parkinson"),
    ("ENGIN COMPORTANT DES SOURCES D'ENERGIE A BASE DE BATTERIES LITHIUM-ION", "fr",
     "Engin comportant des sources d'énergie à base de batteries lithium-ion"),
    ("METHOD FOR CAPTURING CO2 USING H2SO4, AND LED LIGHTING IN 5G NETWORKS", "en",
     "Method for capturing CO₂ using H₂SO₄, and LED lighting in 5G networks"),
    ("END STRUCTURE FOR RAILWAY VEHICLE I.E. TRAM", "en", "End structure for railway vehicle i.e. tram"),
    ("Titre déjà en casse mixte : ADN", "fr", "Titre déjà en casse mixte : ADN"),
])
def test_case_restoration(raw, language, expected):
    assert clean(raw, "title", language) == expected


def test_damaged_inpi_patent_title():
    raw = ("<SUP2/>? <SUB2/>?2?NOBLE METAL-PROMOTED INO <NS1:SUB>3</NS1:SUB>?CATALYST FOR THE HYDROGENATION OF "
            "CO <NS2:SUB>2</NS2:SUB>?TO METHANOL")
    assert clean(raw, "patent_title", "en") == "Noble metal-promoted INO₃ catalyst for the hydrogenation of CO₂ " \
                                                   "to methanol"


def test_abstract_paragraphs_and_lists():
    raw = ("Le procédé comprend : • une étape (E1), • une étape (E2) d'un angle relatif (α). "
            "<P>PROBLEM TO BE SOLVED: To provide a joystick. <P>SOLUTION: The joystick")
    assert clean(raw, "abstract") == ("Le procédé comprend :\n• une étape (E1),\n• une étape (E2) d'un angle relatif"
                                        " (α).\nPROBLEM TO BE SOLVED: To provide a joystick.\nSOLUTION: The joystick")


@pytest.mark.parametrize("raw, expected", [
    ("between 2-5 mm", "between 2–5 mm"), ("1990-2000", "1990–2000"), ("at -20 °C", "at −20 °C"),
    ("a stick - that moves", "a stick – that moves"), ("WAO - ARIA - GA²LEN", "WAO – ARIA – GA²LEN"),
    ("COVID-19", "COVID-19"), ("5-HT7 receptor", "5-HT7 receptor"), ("IL-6", "IL-6"), ("lithium-ion", "lithium-ion"),
    ("1,3-propanediol", "1,3-propanediol"), ("4-5-dihydro", "4-5-dihydro"), ("pages 12-15", "pages 12–15"),
])
def test_dashes(raw, expected):
    assert dashes(raw) == expected


@pytest.mark.parametrize("raw, expected", [
    ("CO2", "CO₂"), ("H2O", "H₂O"), ("SiO2", "SiO₂"), ("Li7La3Zr2O12", "Li₇La₃Zr₂O₁₂"), ("KNO3", "KNO₃"),
    ("Ti6Al4V", "Ti₆Al₄V"), ("PC12 cells", "PC12 cells"), ("NS1 protein", "NS1 protein"), ("F16", "F16"),
    ("COVID-19", "COVID-19"), ("A320", "A320"), ("5G", "5G"),
])
def test_formulas(raw, expected):
    assert formulas_to_subscripts(raw) == expected


def test_name_and_identifier_profiles():
    assert clean("Jos&eacute; Mar&iacute;a  P&eacute;rez ", "name") == "José María Pérez"
    assert clean(" 10.1002/mabi.201000261 ", "identifier") == "10.1002/mabi.201000261"
    assert clean(None) is None and clean_text(3) == 3


def test_safeguard_never_truncates():
    # a fragment that would lose the end of the text is rejected in favour of the decoded text
    raw = "Results $\\begin{unclosed 99% of 12 cases and 34 more"
    assert "34" in clean(raw, "title")


def test_clean_column_distinct_values():
    s = pd.Series(["CO<sub>2</sub>", None, "CO<sub>2</sub>", "x"])
    assert clean_column(s).tolist()[:2] == ["CO₂", None] and clean_column(s).tolist()[3] == "x"


@pytest.mark.parametrize("raw, expected", [
    ("essential oil ofJacobaea maritima", "essential oil of Jacobaea maritima"),
    ("Resistance inEnterobacteriaceae", "Resistance in Enterobacteriaceae"),
    ("In VitroEffects of Tafluprost", "In Vitro Effects of Tafluprost"),
    ("WarpMap with GaAs, NiTi, iTreg, iPhone, McDonald and LabVIEW", "WarpMap with GaAs, NiTi, iTreg, iPhone, McDonald and LabVIEW"),
])
def test_glued_words(raw, expected):
    assert clean(raw, "title") == expected


def test_isolated_cp1252():
    raw = "entendiéndose que: \x93arilo\x94 significa, -Y¹-NR\x92R\x92\x92, -C(O)-R\x92, oxo"
    assert clean(raw, "abstract") == "entendiéndose que: “arilo” significa, -Y¹-NR′R″, -C(O)-R′, oxo"


@pytest.mark.parametrize("raw, expected", [
    ("est mis en \x9cuvre par", "est mis en œuvre par"), ("comprend : \x96 une étape", "comprend : – une étape"),
    ("x \x89¤ 5 et y \x89¥ 2", "x ≤ 5 et y ≥ 2"), ("a \x88\x88 E", "a ∈ E"),
])
def test_cp1252_and_lost_byte(raw, expected):
    assert clean(raw, "abstract") == expected


@pytest.mark.parametrize("raw, expected", [
    ("Pelargonidin 3-<i>O</i>-(6-<i>O</i>-Malonyl-<i>β</i>-<scp>D</scp>-glucoside) in<i>Fragaria</i>x<i>ananassa</i>Duch.",
     "Pelargonidin 3-O-(6-O-Malonyl-β-D-glucoside) in Fragaria x ananassa Duch."),
    ("<i>IDH1</i>and<i>IDH2</i>Mutations in Gliomas", "IDH1 and IDH2 Mutations in Gliomas"),
    ("Resistance of<i>Brassica</i>to<i>Xanthomonas campestris</i>pv.<i>campestris</i>in the Field",
     "Resistance of Brassica to Xanthomonas campestris pv. campestris in the Field"),
    ("New generation of <i>lox</i>P‐mutated cassettes", "New generation of loxP-mutated cassettes"),
    ("Heparin and <i>N</i>,<i>N</i>,<i>N</i>-Trimethyl", "Heparin and N,N,N-Trimethyl"),
])
def test_glued_italics(raw, expected):
    assert clean(raw, "title") == expected


def test_corrections_by_doi():
    raw = "Malonyl-<i>β</i>-<scp>D</scp>-glueoside) in<i>Fragaria</i>x<i>ananassa</i>Dueh. cv. Nyoho"
    titles = pd.Series([raw, raw, None])
    dois = pd.Series(["https://doi.org/10.1271/BBB.59.1157", "10.1/other", "10.1271/bbb.59.1157"])
    output = clean_column(titles, "title", keys=dois).tolist()
    assert output[0] == "Malonyl-β-D-glucoside) in Fragaria x ananassa Duch. cv. Nyoho"
    assert output[1] == "Malonyl-β-D-glueoside) in Fragaria x ananassa Dueh. cv. Nyoho" and output[2] is None
