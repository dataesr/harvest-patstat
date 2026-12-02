"""p06b: each distinct name is queried only once, errors are counted and retried (mocked API)"""
import pandas as pd
import pytest
import requests

from patstat import p06b_collecteIdRef as p06b
from patstat import pydref


@pytest.fixture
def mocked_api(monkeypatch):
    calls = []
    failures = {"Paul Martin": 1}  # fails on the first call then succeeds

    def identify(self, name):
        calls.append(name)
        if failures.get(name, 0) > 0:
            failures[name] -= 1
            raise requests.exceptions.ReadTimeout()
        if name == "Jean Dupont":
            return {"status": "found", "idref": "idref123"}
        if name == "Toujours Erreur":
            raise requests.exceptions.HTTPError("429")
        return {"status": "not_found"}

    monkeypatch.setattr(pydref.Pydref, "identify", identify)
    # a single process: the mocked calls stay visible to the test
    monkeypatch.setattr(p06b, "N_PROCESSES", 1)
    return calls


def test_distinct_names_errors_and_transfer(mocked_api, tmp_path, monkeypatch):
    part = pd.DataFrame({"person_id": [1, 2, 3, 4, 5, 6],
                         "name_corrige": ["Jean Dupont", "Jean Dupont", "Paul Martin", "Toujours Erreur",
                                          "Mononyme", "Avec Idref"],
                         "idref": [None, None, None, None, None, "idref999"],
                         "country_corrected": ["FR"] * 6, "earliest_filing_date": ["2010-01-01"] * 6})
    part.to_csv(tmp_path / "part_individuals.csv", sep="|", index=False)
    monkeypatch.setattr(p06b, "DATA_PATH", str(tmp_path))
    monkeypatch.setattr(p06b.types, "part_entp_types", {"name_corrige": str, "idref": str})
    p06b.collecte()

    # Jean Dupont queried once for two person_id; single-word name and already identified row excluded
    assert mocked_api.count("Jean Dupont") == 1
    assert "Mononyme" not in mocked_api and "Avec Idref" not in mocked_api
    # errors retried once
    assert mocked_api.count("Paul Martin") == 2 and mocked_api.count("Toujours Erreur") == 2

    res = pd.read_csv(tmp_path / "part_individuals_p06b.csv", sep="|", dtype=str).set_index("person_id")
    assert res.loc["1", "idref"] == "idref123" and res.loc["2", "idref"] == "idref123"
    assert res.loc["6", "idref"] == "idref999"
    errors = pd.read_csv(tmp_path / "IdRef_erreurs.csv", sep="|", dtype=str)
    assert list(errors["name_corrige"]) == ["Toujours Erreur"] and list(errors["erreur"]) == ["HTTPError"]


def test_missing_record_ignored(monkeypatch):
    class Response:
        def __init__(self, code, text=""):
            self.status_code, self.text = code, text

        def raise_for_status(self):
            if self.status_code >= 400:
                raise requests.exceptions.HTTPError(str(self.status_code))

        def json(self):
            # no name field: the Solr filter lets it through, the record (404) discards the candidate
            return {"response": {"docs": [{"ppn_z": "1"}]}}

    def get(url, **kwargs):
        assert kwargs.get("timeout") == 10
        return Response(200, "{}") if "Solr" in url else Response(404)

    monkeypatch.setattr(pydref.requests, "get", get)
    assert pydref.Pydref().identify("Jean Dupont")["status"] == "not_found"

    monkeypatch.setattr(pydref.requests, "get", lambda url, **kw: Response(503))
    with pytest.raises(requests.exceptions.HTTPError):
        pydref.Pydref().identify("Jean Dupont")


def test_several_processes(monkeypatch):
    """spread over 2 processes (fork to keep the mocked API): all names come back, only once"""
    monkeypatch.setattr(pydref.Pydref, "identify",
                        lambda self, name: {"status": "found", "idref": f"idref{len(name)}"} if name.startswith("A")
                        else {"status": "not_found"})
    monkeypatch.setattr(p06b, "N_PROCESSES", 2)
    monkeypatch.setattr(p06b, "MP_CONTEXT", "fork")
    names = pd.DataFrame({"name_corrige": [f"A name{i}" for i in range(5)] + [f"B name{i}" for i in range(6)]})
    res = p06b.query_names(names)
    assert sorted(res["name_corrige"]) == sorted(names["name_corrige"])
    assert (res["statut"] == "found").sum() == 5 and (res["statut"] == "not_found").sum() == 6


def test_solr_filter_before_record(monkeypatch):
    """a candidate whose Solr name does not match triggers no record download"""
    doc_ok = {"ppn_z": "1", "bestnom_t": ["dupont"], "bestprenom_t": ["jean"],
              "persname_t": ["Dupont, Jean (1970-....)"]}
    doc_other = {"ppn_z": "2", "bestnom_t": ["dupont-martin"], "bestprenom_t": ["jean"],
                 "persname_t": ["Dupont-Martin, Jean", "Dupont, Jean-Claude"]}
    assert pydref.Pydref().name_possible("Jean Dupont", doc_ok)
    assert pydref.Pydref().name_possible("DUPONT Jean", doc_ok)
    assert pydref.Pydref().name_possible("Jean Dupont-Martin", doc_other)
    assert not pydref.Pydref().name_possible("Jean Dupont", doc_other)
    assert pydref.Pydref().name_possible("Jean Dupont", {"ppn_z": "3"})  # no name: no filtering

    records = []
    monkeypatch.setattr(pydref.Pydref, "query", lambda self, q: {"response": {"docs": [doc_ok, doc_other]}})
    monkeypatch.setattr(pydref.Pydref, "get_idref_notice", lambda self, ppn: records.append(ppn) or "")
    pydref.Pydref().identify("Jean Dupont")
    assert records == ["1"]


def test_country_restriction_and_age_check(tmp_path, monkeypatch):
    """only person_id with an FR row are queried; < 16 years old discarded, > 90 years old kept but flagged"""
    births = {"Jean Jeune": "2000-01-01", "Paul Age": "1929-01-01", "Luc Normal": "1970-01-01",
              "Sans Date": None}
    calls = []

    def identify(self, name):
        calls.append(name)
        return {"status": "found", "idref": f"idref_{name.split()[1]}", "birth_date": births.get(name)}

    monkeypatch.setattr(pydref.Pydref, "identify", identify)
    monkeypatch.setattr(p06b, "N_PROCESSES", 1)
    part = pd.DataFrame({
        "person_id": [1, 1, 2, 3, 4, 5],
        "name_corrige": ["Jean Jeune", "Jean Jeune", "Paul Age", "Luc Normal", "Hors France", "Sans Date"],
        "idref": [None] * 6,
        # person_id 1: one FR row is enough; person_id 4: no FR row
        "country_corrected": ["US", "FR", "FR", "FR", "DE", "FR"],
        "earliest_filing_date": ["2010-03-01", "2012-01-01", "2013-05-01", "2005-01-01", "2010-01-01",
                                 "2010-01-01"]})
    part.to_csv(tmp_path / "part_individuals.csv", sep="|", index=False)
    monkeypatch.setattr(p06b, "DATA_PATH", str(tmp_path))
    monkeypatch.setattr(p06b.types, "part_entp_types", {"name_corrige": str, "idref": str})
    p06b.collecte()

    assert "Hors France" not in calls and "Jean Jeune" in calls
    res = pd.read_csv(tmp_path / "part_individuals_p06b.csv", sep="|", dtype=str)
    idref = res.groupby("person_id")["idref"].first()
    assert idref.isna()["1"]  # 10 years old at first filing: discarded (all its rows)
    assert idref["2"] == "idref_Age"  # 84 years old: kept
    assert idref["3"] == "idref_Normal" and idref["5"] == "idref_Date"  # no birth: no check
    assert idref.isna()["4"]
    discarded = pd.read_csv(tmp_path / "IdRef_ecartes_age.csv", sep="|", dtype=str)
    assert list(discarded["person_id"]) == ["1"]
    assert pd.read_csv(tmp_path / "IdRef_a_verifier.csv", sep="|").empty


def test_age_check_thresholds():
    df = pd.DataFrame({"naissance": [1990, 1920, 1929, None], "annee_min": [2005, 2000, 2013, 2000],
                       "annee_max": [2006, 2015, 2013, 2001]})
    kept, discarded, to_check = p06b.check_age(df)
    assert list(discarded.index) == [0]  # 15 years old
    assert list(to_check.index) == [1]  # 95 years old at last filing, kept
    assert list(kept.index) == [1, 2, 3]


def test_no_patent_domains():
    assert pydref.no_patent_domain(["Docteur en psychologie (Paris 8, 2005)"]) == "psycholog"
    assert pydref.no_patent_domain(["Maître de conférences en littérature comparée"]) == "litterat"
    assert pydref.no_patent_domain(["Thèse de doctorat en Sciences économiques"]) == "sciences economiques"
    # scientists and physicians kept; no false positive on a word containing the beginning of another
    assert pydref.no_patent_domain(["Docteur en chimie organique", "Docteur en médecine"]) is None
    assert pydref.no_patent_domain(["Lettres et sciences", "Histoire des matériaux", "photonique"]) is None
    assert pydref.no_patent_domain([]) is None


def test_literary_candidate_discarded(monkeypatch):
    """two namesakes: the literature specialist is discarded, the chemist is identified"""
    def record(note):
        return ('<record><datafield tag="200"><subfield code="a">Dupont</subfield><subfield code="b">Jean'
                f'</subfield></datafield><datafield tag="340"><subfield code="a">{note}</subfield></datafield>'
                '</record>')
    records = {"1": record("Docteur en littérature française"), "2": record("Chimiste au CNRS")}
    monkeypatch.setattr(pydref.Pydref, "query",
                        lambda self, q: {"response": {"docs": [{"ppn_z": "1"}, {"ppn_z": "2"}]}})
    monkeypatch.setattr(pydref.Pydref, "get_idref_notice", lambda self, ppn: records[ppn])
    monkeypatch.setattr(pydref.Pydref, "author_theses", lambda self, ppn: [])
    res = pydref.Pydref().identify("Jean Dupont")
    assert res["status"] == "found" and res["idref"] == "idref2" and res["preuve"] == "ingenieur"


def test_non_science_theses(monkeypatch):
    """thesis classified outside science (e.g. Arabic-Islamic studies, TEF 490/890/290): candidate discarded"""
    class Response:
        def __init__(self, code, text="", content=None):
            self.status_code, self.text, self._content = code, text, content

        def raise_for_status(self):
            if self.status_code >= 400:
                raise requests.exceptions.HTTPError(str(self.status_code))

        def json(self):
            return self._content

    def sudoc(tef, discipline):
        return ("<record>" + "".join(f'<datafield tag="686"><subfield code="a">{c}</subfield>'
                                     f'<subfield code="2">TEF</subfield></datafield>' for c in tef)
                + f'<datafield tag="328"><subfield code="c">{discipline}</subfield></datafield></record>')

    biblio = {"sudoc": {"result": {"role": [
        {"roleName": "Auteur", "doc": {"citation": "Titre / X ; sous la direction de Y", "referentiel": "sudoc",
                                       "ppn": "T1"}},
        {"roleName": "Préfacier", "doc": [{"citation": "Autre ; sous la direction de Z", "referentiel": "sudoc",
                                           "ppn": "T9"}]}]}}}
    theses = {"T1": sudoc(["490", "890"], "Études arabo-islamiques")}
    read = []

    def get(url, **kw):
        assert kw.get("timeout") == 10
        if "biblio" in url:
            return Response(200, "x", biblio)
        read.append(url)
        return Response(200, theses[url.split("/")[-1].replace(".xml", "")])

    monkeypatch.setattr(pydref.requests, "get", get)
    p = pydref.Pydref()
    assert p.theses_domain("1") == "TEF 490,890"
    assert len(read) == 1  # the prefacer role is not read
    theses["T1"] = sudoc(["490", "610"], "Médecine")
    assert p.theses_domain("1") is None  # one scientific class is enough
    theses["T1"] = sudoc([], "Psychologie")
    assert p.theses_domain("1") == "psycholog"  # without TEF: discipline
    theses["T1"] = sudoc([], "Odontologie")
    assert p.theses_domain("1") is None
    monkeypatch.setattr(pydref.requests, "get", lambda url, **kw: Response(404))
    assert p.theses_domain("1") is None  # no bibliography


def test_engineer_filter(monkeypatch):
    theses = {}
    monkeypatch.setattr(pydref.Pydref, "author_theses", lambda self, ppn: theses.get(ppn, []))
    p = pydref.Pydref()
    theses["sci"] = [{"tef": ["620"], "disciplines": ["Génie des procédés"]}]
    theses["lit"] = [{"tef": ["890"], "disciplines": ["Littérature"]}]
    assert p.check_domain("sci", []) == ("these", None)
    assert p.check_domain("x", ["Ingénieur ENSAM, R&D chez Valeo"]) == ("ingenieur", None)
    # non-science thesis: discarded even if the notes mention a researcher
    assert p.check_domain("lit", ["Chercheur au CNRS"])[1] == "thesis TEF 890"
    # neither thesis nor evidence: discarded, unless require_evidence is disabled
    assert p.check_domain("x", ["Né à Lyon"])[1] == pydref.NO_EVIDENCE_REASON
    p.require_evidence = False
    assert p.check_domain("x", ["Né à Lyon"]) == (None, None)
    assert pydref.engineer_evidence(["Directrice de recherche Inserm"]) == "inserm"
    assert pydref.engineer_evidence(["Professeur de lettres", "insatiable"]) is None


def test_cited_applicant_confirms_and_recovers(tmp_path, monkeypatch):
    """record citing a patent applicant: 'deposant' evidence; candidate without evidence recovered only this way"""
    responses = {
        "Jean Trouve": {"status": "found", "idref": "idref1", "preuve": "these",
                        "notes": ["Ingénieur chez Fluigent Paris en 2024"]},
        "Paul Repeche": {"status": "not_found_sans_preuve", "idref": "idref2",
                         "notes": ["Responsable produit, Bostik"]},
        "Luc Ecarte": {"status": "not_found_sans_preuve", "idref": "idref3", "notes": ["Professeur de piano"]}}
    monkeypatch.setattr(pydref.Pydref, "identify", lambda self, name: responses[name])
    monkeypatch.setattr(p06b, "N_PROCESSES", 1)
    part = pd.DataFrame({"person_id": [1, 2, 3], "name_corrige": list(responses), "idref": [None] * 3,
                         "key_appln_nr": ["A1", "A2", "A3"], "country_corrected": ["FR"] * 3,
                         "earliest_filing_date": ["2020-01-01"] * 3})
    part.to_csv(tmp_path / "part_individuals.csv", sep="|", index=False)
    pd.DataFrame({"key_appln_nr": ["A1", "A2", "A3"], "name_corrige": ["Fluigent Sa", "", "Arkema"],
                  "name_source": ["FLUIGENT", "BOSTIK SA", "ARKEMA"]}).to_csv(
        tmp_path / "part_entp.csv", sep="|", index=False)
    monkeypatch.setattr(p06b, "DATA_PATH", str(tmp_path))
    monkeypatch.setattr(p06b.types, "part_entp_types", {"name_corrige": str, "idref": str})
    p06b.collecte()

    nv = pd.read_csv(tmp_path / "IdRef_nouveaux.csv", sep="|", dtype=str).set_index("person_id")
    assert nv.loc["1", "preuve"] == "deposant" and nv.loc["2", "preuve"] == "deposant"
    assert "3" not in nv.index
    res = pd.read_csv(tmp_path / "part_individuals_p06b.csv", sep="|", dtype=str).set_index("person_id")
    assert res.loc["2", "idref"] == "idref2" and pd.isna(res.loc["3", "idref"])


def test_identify_candidate_without_evidence(monkeypatch):
    record = ('<record><datafield tag="200"><subfield code="a">Dupont</subfield><subfield code="b">Jean'
              '</subfield></datafield><datafield tag="340"><subfield code="a">Né à Lyon</subfield></datafield>'
              '</record>')
    monkeypatch.setattr(pydref.Pydref, "query", lambda self, q: {"response": {"docs": [{"ppn_z": "1"}]}})
    monkeypatch.setattr(pydref.Pydref, "get_idref_notice", lambda self, ppn: record)
    monkeypatch.setattr(pydref.Pydref, "author_theses", lambda self, ppn: [])
    res = pydref.Pydref().identify("Jean Dupont")
    assert res["status"] == "not_found_sans_preuve" and res["idref"] == "idref1" and res["notes"] == ["Né à Lyon"]


def test_resume_errors(tmp_path, monkeypatch):
    """resume: only the names of IdRef_erreurs are queried again, the idref already assigned are kept"""
    calls = []

    def identify(self, name):
        calls.append(name)
        return {"status": "found", "idref": "idref_repris", "preuve": "these", "notes": []}

    monkeypatch.setattr(pydref.Pydref, "identify", identify)
    monkeypatch.setattr(p06b, "N_PROCESSES", 1)
    pd.DataFrame({"person_id": [1, 2, 3], "name_corrige": ["Deja Trouve", "En Erreur", "Non Trouve"],
                  "idref": ["idref_deja", None, None], "country_corrected": ["FR"] * 3,
                  "earliest_filing_date": ["2020-01-01"] * 3}).to_csv(
        tmp_path / "part_individuals_p06b.csv", sep="|", index=False)
    pd.DataFrame({"name_corrige": ["En Erreur"], "erreur": ["ReadTimeout"]}).to_csv(
        tmp_path / "IdRef_erreurs.csv", sep="|", index=False)
    pd.DataFrame({"name_corrige": ["Deja Trouve"], "person_id": [1], "idref": ["idref_deja"], "preuve": ["these"],
                  "naissance": [1970], "annee_min": [2020], "annee_max": [2020]}).to_csv(
        tmp_path / "IdRef_nouveaux.csv", sep="|", index=False)
    monkeypatch.setattr(p06b, "DATA_PATH", str(tmp_path))
    monkeypatch.setattr(p06b.types, "part_entp_types", {"name_corrige": str, "idref": str})
    p06b.collecte(resume=True)

    assert calls == ["En Erreur"]
    res = pd.read_csv(tmp_path / "part_individuals_p06b.csv", sep="|", dtype=str).set_index("person_id")
    assert res.loc["1", "idref"] == "idref_deja" and res.loc["2", "idref"] == "idref_repris"
    assert pd.isna(res.loc["3", "idref"])
    nv = pd.read_csv(tmp_path / "IdRef_nouveaux.csv", sep="|", dtype=str)
    assert list(nv["idref"]) == ["idref_deja", "idref_repris"]
    assert pd.read_csv(tmp_path / "IdRef_erreurs.csv", sep="|").empty


def test_death_check():
    """born 1918, died 2011: filings 2014-2016 discarded, and those of 2010 (92 years old) of the same IdRef too"""
    df = pd.DataFrame({"idref": ["b", "b", "e", "c", "d"], "naissance": [1918, 1918, 1940, 1930, 1950],
                       "deces": [2011, 2011, 2011, 2005, None], "annee_min": [2010, 2014, 2012, 2000, 2000],
                       "annee_max": [2010, 2016, 2012, 2007, 2030]})
    kept, discarded, flagged = p06b.check_death(df)
    # idref e: first filing 2012 = death + 1, within the margin: kept
    assert sorted(discarded.index) == [0, 1] and sorted(kept.index) == [2, 3, 4]
    assert list(flagged.index) == [3]  # last filing 2007 after death in 2005
    assert p06b.idref_form("Berthet", "Pierre", 1918, 2011) == "Berthet, Pierre (1918-2011)"
    assert p06b.idref_form("Dupont", "Jean", "1970", "") == "Dupont, Jean (1970-....)"
    assert p06b.idref_form("Dupont", "", None, None) == "Dupont"


def test_enrich(tmp_path, monkeypatch):
    """records read again: name form, death; pair filed after death removed from all the files"""
    records = {"idrefB": ("Berthet", "Pierre", 1918, 2011), "idrefD": ("Dupont", "Jean", 1970, None)}
    monkeypatch.setattr(p06b, "read_record", lambda i: (i,) + records[i])
    monkeypatch.setattr(p06b, "DATA_PATH", str(tmp_path))
    pd.DataFrame({"name_corrige": ["Pierre Berthet", "Pierre Berthet", "Jean Dupont"], "person_id": ["1", "2", "3"],
                  "idref": ["idrefB", "idrefB", "idrefD"], "preuve": ["ingenieur", "ingenieur", "these"],
                  "naissance": ["1918", "1918", "1970"], "annee_min": ["2010", "2016", "2000"],
                  "annee_max": ["2010", "2016", "2000"]}).to_csv(tmp_path / "IdRef_nouveaux.csv", sep="|",
                                                                  index=False)
    part = pd.DataFrame({"person_id": ["1", "2", "2", "3", "4"],
                         "name_corrige": ["Pierre Berthet", "Pierre Berthet", "Pierre Berthet", "Jean Dupont", "X Y"],
                         "idref": ["idrefB", "idrefB", "idrefB", "idrefD", "idref_ancien"], "other": ["a"] * 5})
    part.to_csv(tmp_path / "part_individuals_p06b.csv", sep="|", index=False)
    part[["name_corrige", "person_id", "idref"]].drop_duplicates().to_csv(
        tmp_path / "IdRef_identifies.csv", sep="|", index=False)
    pd.DataFrame({"name_corrige": ["Pierre Berthet"], "person_id": ["1"], "idref": ["idrefB"], "naissance": ["1918"],
                  "annee_min": ["2010"], "annee_max": ["2010"], "motif": ["over 90 years old"]}).to_csv(
        tmp_path / "IdRef_a_verifier.csv", sep="|", index=False)
    p06b.enrich()

    nv = pd.read_csv(tmp_path / "IdRef_nouveaux.csv", sep="|", dtype=str)
    assert list(nv["person_id"]) == ["3"] and nv.loc[0, "forme_idref"] == "Dupont, Jean (1970-....)"
    assert sorted(pd.read_csv(tmp_path / "IdRef_ecartes_deces.csv", sep="|", dtype=str)["person_id"]) == ["1", "2"]
    res = pd.read_csv(tmp_path / "part_individuals_p06b.csv", sep="|", dtype=str, keep_default_na=False)
    assert list(res["idref"]) == ["", "", "", "idrefD", "idref_ancien"] and list(res["other"]) == ["a"] * 5
    assert list(pd.read_csv(tmp_path / "IdRef_identifies.csv", sep="|", dtype=str)["person_id"]) == ["3", "4"]
    assert pd.read_csv(tmp_path / "IdRef_a_verifier.csv", sep="|").empty


def test_thesis_patent_subject():
    # biology thesis, antenna patents: inconsistent; C12N patents: consistent
    assert not p06b.subject_consistent(["570", "610"], ["Aspects moléculaires et cellulaires de la biologie"],
                                       {"H01Q1/24", "H04B7/00"})
    assert p06b.subject_consistent(["570"], [], {"C12N15/10", "H01Q1/24"})
    # thesis classified as physics but titled "Mécanique avancée": turbine patents accepted
    assert p06b.subject_consistent(["530"], ["Mécanique avancée"], {"F02C7/00"})
    assert not p06b.subject_consistent(["530"], ["Physique"], {"F16J15/00", "F04D29/00"})
    # applied chemistry and toners (G03G); earth and space sciences and imaging
    assert p06b.subject_consistent(["660"], ["Chimie appliquée"], {"G03G9/08"})
    assert p06b.subject_consistent(["550"], ["Sciences de l'univers"], {"H04N5/00", "G06T7/00"})
    # no check possible: without CPC, without a usable thesis, general sciences
    assert p06b.subject_consistent(["570"], [], set())
    assert p06b.subject_consistent([], [], {"H01Q1/24"})
    assert p06b.subject_consistent(["500"], [], {"H01Q1/24"})


def test_subject_check_engineer_fallback():
    df = pd.DataFrame({"name_corrige": ["A B", "C D", "E F", "G H"], "person_id": ["1", "2", "3", "4"],
                       "idref": ["i1", "i2", "i3", "i4"], "preuve": ["these", "these", "these", "deposant"],
                       "tef": ["570", "570", "570", "570"], "disciplines_these": ["", "", "", ""],
                       "notes": ["", "Ingénieur chez Thales", "", ""]})
    cpc = pd.Series({("A B", "1"): {"H01Q1/24"}, ("C D", "2"): {"H01Q1/24"}, ("E F", "3"): {"C12N1/00"},
                     ("G H", "4"): {"H01Q1/24"}})
    kept, discarded = p06b.check_subject(df, cpc)
    assert list(discarded["person_id"]) == ["1"]
    assert kept.set_index("person_id").loc["2", "preuve"] == "ingenieur"  # fallback on the notes
    assert set(kept["person_id"]) == {"2", "3", "4"}  # cited applicant: no subject check


def test_subject_check_existing(tmp_path, monkeypatch):
    monkeypatch.setattr(p06b, "DATA_PATH", str(tmp_path))
    monkeypatch.setattr(p06b, "read_theses", lambda ids: pd.DataFrame(
        {"idref": ids, "tef": ["570"] * len(ids), "disciplines_these": [""] * len(ids)}))
    monkeypatch.setattr(p06b, "record_notes", lambda ids: pd.Series({i: "" for i in ids}, dtype=object))
    pd.DataFrame({"name_corrige": ["A B", "E F"], "person_id": ["1", "3"], "idref": ["i1", "i3"],
                  "preuve": ["these", "these"], "naissance": ["", ""], "annee_min": ["2010", "2010"],
                  "annee_max": ["2010", "2010"]}).to_csv(tmp_path / "IdRef_nouveaux.csv", sep="|", index=False)
    part = pd.DataFrame({"person_id": ["1", "3"], "name_corrige": ["A B", "E F"], "idref": ["i1", "i3"],
                         "docdb_family_id": ["10", "30"]})
    part.to_csv(tmp_path / "part_individuals_p06b.csv", sep="|", index=False)
    part[["name_corrige", "person_id", "idref"]].to_csv(tmp_path / "IdRef_identifies.csv", sep="|", index=False)
    pd.DataFrame({"docdb_family_id": ["10", "30"], "level": ["groupe", "groupe"],
                  "code": ["H01Q1/24", "C12N1/00"]}).to_csv(tmp_path / "families_technologies.csv", sep="|",
                                                            index=False)
    p06b.check_subject_existing()
    assert list(pd.read_csv(tmp_path / "IdRef_ecartes_sujet.csv", sep="|", dtype=str)["person_id"]) == ["1"]
    nv = pd.read_csv(tmp_path / "IdRef_nouveaux.csv", sep="|", dtype=str)
    assert list(nv["person_id"]) == ["3"] and nv.loc[0, "tef"] == "570"
    res = pd.read_csv(tmp_path / "part_individuals_p06b.csv", sep="|", dtype=str, keep_default_na=False)
    assert list(res["idref"]) == ["", "i3"]


def test_academic_applicant_and_cited_word():
    assert p06b.academic_applicant(["Centre National de la Recherche Scientifique"])
    assert p06b.academic_applicant(["UNIVERSITE DE LORRAINE"])
    assert not p06b.academic_applicant(["Renault SAS", None])
    assert p06b.applicant_word_cited("Ingénieur chez Thales Avionics", ["THALES SA"])
    # common words, legal forms and substrings are not enough
    assert not p06b.applicant_word_cited("Ingénieur, Technologies de France", ["Technologies France SAS"])
    assert not p06b.applicant_word_cited("Ingénieur chez Thalesia", ["Thales"])
    assert not p06b.applicant_word_cited("", ["Thales"])


def test_engineer_check():
    df = pd.DataFrame({
        "name_corrige": ["A B", "A B", "C D", "E F", "G H", "I J", "K L"],
        "person_id": ["1", "2", "3", "4", "5", "6", "7"],
        "idref": ["i1", "i1", "i3", "i4", "i5", "i6", "i7"],
        "preuve": ["ingenieur", "ingenieur", "ingenieur", "ingenieur", "ingenieur", "these", "ingenieur"],
        "notes": ["Ingénieur", "Ingénieur", "Ingénieur", "Ingénieur chez Valeo", "Ingénieur", "", "Ingénieur"],
        "nb_solr": [3, 3, 1, 4, 4, 9, None]})
    applicants = pd.Series({("A B", "1"): {"Renault"}, ("A B", "2"): {"CNRS"}, ("C D", "3"): {"Renault"},
                            ("E F", "4"): {"VALEO SA"}, ("G H", "5"): {"Renault"}, ("K L", "7"): set()})
    kept, discarded = p06b.check_engineer(df, applicants)
    # i1: an academic applicant on one of its pairs; i3: unique name; i4: applicant in the record;
    # i6: thesis evidence; i7: unknown nb_solr; i5: discarded
    assert list(discarded["idref"]) == ["i5"] and discarded["motif"].iloc[0] == p06b.ENGINEER_REASON
    assert sorted(set(kept["idref"])) == ["i1", "i3", "i4", "i6", "i7"]


def test_engineer_check_existing(tmp_path, monkeypatch):
    monkeypatch.setattr(p06b, "DATA_PATH", str(tmp_path))
    monkeypatch.setattr(p06b, "solr_count_by_name", lambda names: pd.Series({"A B": 1, "C D": 5}, dtype=object))
    monkeypatch.setattr(p06b, "record_notes", lambda ids: pd.Series({i: "Ingénieur" for i in ids}, dtype=object))
    pd.DataFrame({"name_corrige": ["A B", "C D", "E F"], "person_id": ["1", "2", "3"], "idref": ["i1", "i2", "i3"],
                  "preuve": ["ingenieur", "ingenieur", "these"], "naissance": ["", "", ""],
                  "annee_min": ["2010"] * 3, "annee_max": ["2010"] * 3}).to_csv(
        tmp_path / "IdRef_nouveaux.csv", sep="|", index=False)
    part = pd.DataFrame({"person_id": ["1", "2", "3"], "name_corrige": ["A B", "C D", "E F"],
                         "idref": ["i1", "i2", "i3"], "key_appln_nr": ["k1", "k2", "k3"]})
    part.to_csv(tmp_path / "part_individuals_p06b.csv", sep="|", index=False)
    part[["name_corrige", "person_id", "idref"]].to_csv(tmp_path / "IdRef_identifies.csv", sep="|", index=False)
    pd.DataFrame({"key_appln_nr": ["k1", "k2", "k3"], "name_corrige": ["Renault", "Renault", "Renault"],
                  "name_source": ["", "", ""]}).to_csv(tmp_path / "part_entp.csv", sep="|", index=False)
    p06b.check_engineer_existing()
    assert list(pd.read_csv(tmp_path / "IdRef_ecartes_ingenieur.csv", sep="|", dtype=str)["idref"]) == ["i2"]
    nv = pd.read_csv(tmp_path / "IdRef_nouveaux.csv", sep="|", dtype=str, keep_default_na=False)
    assert list(nv["idref"]) == ["i1", "i3"] and nv.loc[0, "nb_solr"] == "1"
    res = pd.read_csv(tmp_path / "part_individuals_p06b.csv", sep="|", dtype=str, keep_default_na=False)
    assert list(res["idref"]) == ["i1", "", "i3"]
    assert list(pd.read_csv(tmp_path / "IdRef_identifies.csv", sep="|", dtype=str)["idref"]) == ["i1", "i3"]
