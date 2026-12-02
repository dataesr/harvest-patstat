"""p06: sex queries (mocked API): name encoding, timeout, errors counted and retried, proba"""
import pandas as pd
import pytest
import requests

from patstat import p06_clean_participants_individuals as p06


class Response:
    def __init__(self, code, content=None):
        self.status_code, self._content = code, content or {}

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.exceptions.HTTPError(str(self.status_code))

    def json(self):
        return self._content


def detected(sex, proportion):
    return {"status": "detected", "data": [{"firstnames_detected": [
        {"gender": sex, f"proportion_{sex}": proportion, "nb_occurrences_with_gender": 42}]}]}


@pytest.fixture
def mocked_api(monkeypatch):
    calls = []
    failures = {"Paul Martin": 1}

    def get(self, url, params=None, headers=None, timeout=None):
        assert timeout == 10 and url == p06.SEX_URL
        name = params["q"]
        calls.append(name)
        if failures.get(name, 0) > 0:
            failures[name] -= 1
            raise requests.exceptions.ReadTimeout()
        if name == "Toujours Erreur":
            return Response(503)
        if name == "Jean Dupont":
            return Response(200, detected("M", 0.987))
        if name == "Marie & Co":
            return Response(200, detected("F", 0.9))
        return Response(200, {"status": "not_detected"})

    monkeypatch.setattr(requests.Session, "get", get)
    return calls


def test_proba_not_rounded_for_men(mocked_api):
    assert p06.get_sex_proba_from_name("Jean Dupont", requests.Session()) == ("M", 0.987, 42, "detected")
    # the name is passed as a parameter (encoded by requests), not glued to the URL
    assert p06.get_sex_proba_from_name("Marie & Co", requests.Session())[0] == "F"
    assert "Marie & Co" in mocked_api


def test_errors_counted_and_retried(mocked_api, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    names = pd.DataFrame({"name_corrige": ["Jean Dupont", "Paul Martin", "Toujours Erreur", "Inconnu Total"]})
    res = p06.collect_sex(names).set_index("name_corrige")
    assert res.loc["Jean Dupont", "sex"] == "M"
    assert res.loc["Paul Martin", "error"] == "not_detected"  # succeeded on the second pass
    assert res.loc["Toujours Erreur", "error"] == "erreur"
    assert res.loc["Toujours Erreur", "type_erreur"] == "HTTPError"
    assert mocked_api.count("Paul Martin") == 2 and mocked_api.count("Jean Dupont") == 1
    errors = pd.read_csv(tmp_path / "sex_erreurs.csv", sep="|", dtype=str)
    assert list(errors["name_corrige"]) == ["Toujours Erreur"]
    assert len(res) == 4
