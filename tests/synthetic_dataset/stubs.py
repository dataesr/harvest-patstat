"""
Replacement of network calls for the synthetic dataset: no request leaves the machine.

- dataESR sex API (p06): known first names -> M / F, otherwise not_detected;
- IdRef (p06b): a few names found, one name timing out on the first call (to exercise the second pass),
  the others not found;
- any other requests call (OPS, INPI, Bodacc, Sirene, scanR... in p07c): 404 response "No results found".
"""
import json
import threading

import requests

from patstat.participants import names

SEXES = {"jean": "M", "paul": "M", "luis": "M", "luc": "M", "marc": "M", "wei": "M",
         "sophie": "F", "claire": "F", "emma": "F", "li": "F"}

# simulated IdRef records by normalized name (sorted words); the notes cite the applicant for the "deposant" proof
IDREF = {
    "dupont jean": dict(status="found", idref="idref900000011", birth_date="1980", preuve="these",
                        notes=["Ingénieur chez Alpha Technologies"], last_name="Dupont", first_name="Jean",
                        tef=[], disciplines_these=[], nb_solr=1),
    "claire moreau": dict(status="found", idref="idref900000022", birth_date="1975", preuve="these",
                          notes=["Docteure en génie biomédical"], last_name="Moreau", first_name="Claire",
                          tef=["610"], disciplines_these=["Génie biomédical"], nb_solr=1),
    "emma leroy": dict(status="not_found_sans_preuve", idref="idref900000033", birth_date="1990", preuve=None,
                       notes=["Historienne de l'art"], last_name="Leroy", first_name="Emma", tef=[],
                       disciplines_these=[], nb_solr=3),
}
# names timing out on the first call only
TIMEOUT_ONCE = {"garcia luis"}
_already_seen = set()
_lock = threading.Lock()


def fake_sex(name, session=None):
    first_names = [m for m in names.normalize_pp(name).split() if m in SEXES]
    if not first_names:
        return "", "", "", "not_detected"
    return SEXES[first_names[0]], 0.98, 1000, "detected"


class FakePydref:
    def __init__(self, *args, **kwargs):
        pass

    def identify(self, query):
        key = names.normalize_pp(query)
        with _lock:
            if key in TIMEOUT_ONCE and key not in _already_seen:
                _already_seen.add(key)
                raise requests.exceptions.ReadTimeout("simulated timeout")
        return dict(IDREF.get(key, {"status": "not_found"}))

    def query(self, name):
        return []

    def author_theses(self, ppn):
        return []


class FakeResponse:
    status_code = 404
    text = ('<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n'
            '<fault xmlns="http://ops.epo.org">\n    <code>SERVER.EntityNotFound</code>\n'
            '    <message>No results found</message>\n</fault>\n')
    content = json.dumps({"access_token": "simulated-token"}).encode()
    ok = False
    headers = {}

    def json(self):
        return {}

    def raise_for_status(self):
        raise requests.exceptions.HTTPError("simulated 404", response=self)


CALLS = []


def _fake_request(*args, **kwargs):
    url = next((a for a in args if isinstance(a, str) and a.startswith("http")), kwargs.get("url", ""))
    CALLS.append(str(url).split("?")[0])
    return FakeResponse()


def install():
    """to be called after importing the patstat modules and before the steps"""
    from patstat import p06_clean_participants_individuals as p06, pydref
    requests.get = requests.post = requests.request = _fake_request
    requests.Session.request = _fake_request
    p06.get_sex_proba_from_name = fake_sex
    pydref.Pydref = FakePydref
