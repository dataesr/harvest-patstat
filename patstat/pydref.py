import re
import requests
import unicodedata
import string
from bs4 import BeautifulSoup
import datetime


def strip_accents(w: str) -> str:
    """Normalize accents and stuff in string."""
    return ''.join(
        c for c in unicodedata.normalize('NFD', w)
        if unicodedata.category(c) != 'Mn')


def delete_punct(w: str) -> str:
    """Delete all punctuation in a string."""
    return w.lower().translate(
        str.maketrans(string.punctuation, len(string.punctuation) * ' '))


def normalize(x):
    return strip_accents(delete_punct(x)).lower().strip()


# disciplines whose specialists almost never file patents: a candidate whose record notes (fields 340 and 300)
# mention one is discarded (namesake of an inventor). Word beginnings, without accents.
# Tested on the checked spring2026 sample (100 IdRef): no correct IdRef discarded. No "médecine":
# physicians do file patents (medical devices); no overly broad words ("lettres", "histoire", "artiste")
# which hit correct IdRef.
NO_PATENT_DOMAINS = [
    "theater", "theatre", "poet", "poesie", "dramaturge", "fotobiografia", "photgrapher", "photograph",
    "litterat", "litterair", "psycholog", "psychanaly", "philosoph", "sociolog", "linguist", "theolog", "musicolog",
    "musicien", "compositeur", "ecrivain", "romancier", "comedien", "cineast", "peintre", "sculpteur", "historien",
    "histoire de l art", "archeolog", "anthropolog", "ethnolog", "juriste", "avocat", "docteur en droit",
    "doctorat en droit", "sciences juridiques", "sciences de l education", "sciences politiques",
    "science politique", "traducteur", "traductrice", "journalist", "geographe", "economiste",
    "sciences economiques", "docteur en economie", "doctorat en economie"]
RX_NO_PATENT_DOMAINS = re.compile(r"\b(" + "|".join(NO_PATENT_DOMAINS) + ")")


def as_list(x) -> list:
    """JSON value from the biblio service (single object or list) -> list"""
    return x if isinstance(x, list) else ([x] if x else [])


def tef_scientific(code: str) -> bool:
    """Dewey class (TEF) of a thesis in science or technology: 5xx, 6xx (including medicine), 00x (computer science)"""
    return code[:1] in ("5", "6") or code[:2] == "00"


# evidence of an engineering or scientific activity in the record notes (fields 340 and 300), without accents
ENGINEER_EVIDENCE = [
    "ingenieur", "engineer", "chercheur", "researcher", "scientifique", "physicien", "chimiste", "biologiste",
    "informaticien", "mathematicien", "technicien", "laboratoire", "cnrs", "inserm", "inra", "inrae", "inria",
    "cea", "ifpen", "onera", "cnes", "ecole centrale", "ecole polytechnique", "polytechnique", "ecole des mines",
    "ecole nationale superieure", "supelec", "insa", "ensc", "ensam", "arts et metiers", "r d",
    "recherche et developpement", "inventeur", "brevet", "brevets"]
RX_ENGINEER_EVIDENCE = re.compile(r"\b(" + "|".join(ENGINEER_EVIDENCE) + r")\b")


NO_EVIDENCE_REASON = "no scientific thesis and no engineering evidence"


def engineer_evidence(notes: list):
    """first item of ENGINEER_EVIDENCE found in the notes (normalised text), None otherwise"""
    m = RX_ENGINEER_EVIDENCE.search(" ".join(normalize(" ".join(notes)).split()))
    return m.group(1) if m else None


def no_patent_domain(notes: list):
    """first domain of NO_PATENT_DOMAINS found in the notes (normalised text), None otherwise"""
    m = RX_NO_PATENT_DOMAINS.search(" ".join(normalize(" ".join(notes)).split()))
    return m.group(1) if m else None


class Pydref(object):
    """ Wrapper around the PubMed API.
    """

    def __init__(
            self: object
    ) -> None:
        """ Initialization of the object.
            Parameters:
                - None
            Returns:
                - None
        """

        # maximum time for each request (Solr search and record): without a timeout, a record that does not answer
        # blocks the thread forever
        self.timeout = 10
        # check of the discipline of the candidate's theses (IdRef biblio service + Sudoc records); at most
        # max_theses thesis records read per candidate
        self.check_theses = True
        self.max_theses = 3
        # engineer filter: a candidate is kept only if they have a thesis in science or technology or if the notes
        # of their record show an engineering or research activity. Checked spring2026 sample:
        # errors 19 % -> 6 % (14 namesakes out of 18 discarded), 14 correct IdRef out of 78 lost
        self.require_evidence = True
        # theses already read (by ppn): returned with the candidate for the thesis / patents subject check
        self.theses_read = {}

    def query(self: object, query: str):
        """ Method that executes a query agains the idref Solr
            inserting the PubMed data loader.
            Parameters:
                - query     String
            Returns:
                - result    solr output
        """

        solr_query = " AND ".join(query.split(' '))
        params = {'q': 'persname_t: ({})'.format(solr_query),
                  'wt': 'json',
                  'fl': '*',
                  'sort': 'score desc',
                  'version': '2.2'
                  }

        r = requests.get(
            "https://www.idref.fr/Sru/Solr",
            params=params,
            headers=None,
            timeout=self.timeout)
        # an HTTP error (429 rate limit, 5xx...) is raised: it must not pass for "not found"
        r.raise_for_status()
        return r.json() if r.text else {}

    def get_idref_notice(self: object, idref: str):
        """ Method that downloads the xml notice of a given idref;
            '' if the record does not exist (404), error raised for the other HTTP codes
        """

        r = requests.get("http://www.idref.fr/{}.xml".format(idref), timeout=self.timeout)
        if r.status_code == 404:
            return ""
        r.raise_for_status()
        return r.text

    def get_idref(self: object, query: str, living_scientific=True, exact_fullname=True, without_evidence=None):
        """ Method that first permorf a query and then parses the main infos of the results;
        without_evidence (list): receives the candidates discarded only for lack of evidence (engineer filter), which
        the caller can recover (patent applicant cited in the record)
        """

        res = self.query(query)
        # number of IdRef records matching the name (before any filter): a name shared by several persons in
        # IdRef makes the 'ingenieur' evidence alone unreliable (check in p06b)
        nb_solr = res.get('response', {}).get('numFound', len(res.get('response', {}).get('docs', [])))

        possible_match = []

        for d in res.get('response', {}).get('docs', []):
            if 'ppn_z' in d:
                # the Solr result already contains the name: no record download for a name that cannot match
                # exactly (the exact test on the record is kept below)
                if not self.name_possible(query, d):
                    continue
                person = {'idref': "idref{}".format(d['ppn_z']), 'nb_solr': nb_solr}
                notice = self.get_idref_notice(d['ppn_z'])
                if not notice:
                    continue
                soup = BeautifulSoup(notice, 'lxml')
                person_name = self.get_name_from_idref_notice(soup)
                person['last_name'] = person_name.get("last_name")
                person['first_name'] = person_name.get("first_name")
                person['full_name'] = f"{person['first_name']} {person['last_name']}".strip()
                person['full_name2'] = f"{person['last_name']} {person['first_name']}".strip()
                exact_fullname = [normalize(person['full_name']), normalize(person['full_name2'])]

                if normalize(query) not in exact_fullname:
                    print('no exact fullname match')
                    continue
                birth, death = self.get_birth_and_death_date_from_idref_notice(soup)
                if birth:
                    person['birth_date'] = birth
                if death:
                    person['death_date'] = death

                if living_scientific and birth and int(birth[0:4]) < 1900:
                    print(f'skipping birth date {birth}')
                    continue

                identifiers = self.get_identifiers_from_idref_notice(soup)
                person['identifiers'] = identifiers

                person['description'] = self.get_description_from_idref_notice(soup)
                notes = person['description'] + self.get_notes_from_idref_notice(soup)
                person['notes'] = notes
                if living_scientific:
                    domain = no_patent_domain(notes)
                    if domain:
                        print(f'skipping {domain}')
                        continue

                person['gender'] = self.get_gender(soup)

                # last (extra requests): theses and engineer filter
                if living_scientific and (self.check_theses or self.require_evidence):
                    evidence, reason = self.check_domain(d['ppn_z'], notes)
                    if reason:
                        print(f'skipping {reason}')
                        if reason == NO_EVIDENCE_REASON and without_evidence is not None:
                            without_evidence.append(person)
                        continue
                    person['preuve'] = evidence
                    theses = self.theses_read.get(d['ppn_z'], [])
                    person['tef'] = sorted({c for t in theses for c in t["tef"]})
                    person['disciplines_these'] = sorted({x for t in theses for x in t["disciplines"]})

                possible_match.append(person)
        return possible_match

    @staticmethod
    def solr_names(doc: dict) -> set:
        """
        normalised full names ('first last' and 'last first') of a Solr result: preferred name (bestnom/bestprenom,
        field 200 of the record) and variants (persname_t, "Last, First (dates)"); empty set if missing
        """
        pairs = []
        best_last, best_first = doc.get('bestnom_t') or [], doc.get('bestprenom_t') or ['']
        pairs += [(p, n) for n in best_last for p in best_first]
        for form in doc.get('persname_t') or []:
            form = form.split('(')[0]
            last, _, first = form.partition(',')
            pairs.append((first, last))
        result = set()
        for first, last in pairs:
            result.add(normalize(f"{first} {last}"))
            result.add(normalize(f"{last} {first}"))
        return {" ".join(n.split()) for n in result if n.strip()}

    def name_possible(self: object, query: str, doc: dict) -> bool:
        """false only if the Solr result gives names and none matches the query exactly"""
        names = self.solr_names(doc)
        return not names or " ".join(normalize(query).split()) in names

    def identify(self: object, query: str):
        """ Method that try to identify an idref from a simple input
            Return a match only if the solr engine gives exactly one result
        """

        without_evidence = []
        all_idref = self.get_idref(query, without_evidence=without_evidence)
        if not all_idref and len(without_evidence) == 1:
            # a single candidate, discarded for lack of evidence: returned separately, the caller may recover it
            res = without_evidence[0].copy()
            res['status'] = 'not_found_sans_preuve'
            res['nb_homonyms'] = 0
            return res
        if len(all_idref) == 1:
            res = all_idref[0].copy()
            res['status'] = 'found'
            res['nb_homonyms'] = len(all_idref)
            return res
        else:
            res = {}
            res['nb_homonyms'] = len(all_idref)
            if len(all_idref) == 0:
                res['status'] = 'not_found'
            elif len(all_idref) > 1:
                res['status'] = 'not_found_ambiguous'
            return res
        return {}

    def keep_digits(self: object, x: str) -> str:
        """Extract digits from string."""
        return str("".join([c for c in x if c.isdigit()]).strip())

    def valid_idref_date(self: object, x: str):
        """Keep date only if it is a valid year (YYYY) or a valid YYYYMMDD."""
        if len(x) != len(self.keep_digits(x)):
            return None
        if len(x) not in [4, 8]:
            return None

        year = int(x[0:4])
        try:
            month = int(x[4:6])
        except Exception:
            month = 1

        try:
            day = int(x[6:8])
        except Exception:
            day = 1

        try:
            date_str = datetime.datetime(year, month, day).isoformat()
        except Exception:
            print("weird date input {}".format(x))
            date_str = datetime.datetime(year, 1, 1).isoformat()
        return date_str

    def get_name_from_idref_notice(self: object, soup):
        """Get Name from notice."""
        current_name, current_first_name = None, None
        for datafield in soup.find_all("datafield"):
            if (datafield.attrs['tag'] in ['200']):
                current_name, current_first_name = '', ''
                for subfield in datafield.findAll("subfield"):
                    if subfield.attrs['code'] == 'a':
                        current_name = subfield.text
                    if subfield.attrs['code'] == 'b':
                        current_first_name = subfield.text
        return {"last_name": current_name, "first_name": current_first_name}

    def get_birth_and_death_date_from_idref_notice(self: object, soup):
        """Get birth and death dates from notice."""
        birth, death = None, None
        for datafield in soup.find_all("datafield"):
            if (datafield.attrs['tag'] == '103'):
                for subfield in datafield.findAll("subfield"):
                    if subfield.attrs['code'] == 'a':
                        birth = self.valid_idref_date(subfield.text.strip())
                    if subfield.attrs['code'] == 'b':
                        death = self.valid_idref_date(subfield.text.strip())
        return (birth, death)

    def get_identifiers_from_idref_notice(self: object, soup):
        """Get all other identifiers from notice."""
        identifiers = []

        for controlfield in soup.find_all("controlfield"):
            if (controlfield.attrs['tag'] == '001'):
                identifiers.append({'idref': controlfield.text.strip()})
                break

        for datafield in soup.find_all("datafield"):

            if (datafield.attrs['tag'] == '010'):
                for subfield in datafield.findAll("subfield"):
                    if subfield.attrs['code'] == 'a':
                        identifiers.append({'isni': subfield.text.strip()})
                        break

            if (datafield.attrs['tag'] == '033'):
                for subfield in datafield.findAll("subfield"):
                    if subfield.attrs['code'] == 'a':
                        identifiers.append({'ark': subfield.text.strip()})
                        break

            if (datafield.attrs['tag'] == '035'):
                is_ORCID = False
                for subfield in datafield.findAll("subfield"):
                    if subfield.text.strip().upper() == 'ORCID':
                        is_ORCID = True
                        break
                if (is_ORCID):
                    for subfield in datafield.findAll("subfield"):
                        if subfield.attrs['code'] == 'a':
                            identifiers.append({'orcid': subfield.text.strip()})
                            break

            if (datafield.attrs['tag'] == '035'):
                is_sudoc = False
                for subfield in datafield.findAll("subfield"):
                    if subfield.text.strip().upper() == 'SUDOC':
                        is_sudoc = True
                        break
                if (is_sudoc):
                    for subfield in datafield.findAll("subfield"):
                        if subfield.attrs['code'] == 'a':
                            identifiers.append({'sudoc': subfield.text.strip()})
                            break
        return identifiers

    def get_description_from_idref_notice(self: object, soup):
        """Get person's description from notice."""
        descriptions = []
        for datafield in soup.find_all("datafield"):
            if (datafield.attrs['tag'] == '340'):
                for subfield in datafield.findAll("subfield"):
                    if subfield.attrs['code'] == 'a':
                        descriptions.append(subfield.text.strip())
        return descriptions

    def author_theses(self: object, ppn: str) -> list:
        """
        theses authored by the person (IdRef biblio service, Sudoc records whose citation mentions a thesis
        supervision): list of {'tef': Dewey TEF classes (field 686), 'disciplines': field 328 $c}
        """
        r = requests.get(f"https://www.idref.fr/services/biblio/{ppn}.json", timeout=self.timeout)
        if r.status_code == 404 or not r.text:
            return []
        r.raise_for_status()
        docs = [d for ro in as_list(r.json().get("sudoc", {}).get("result", {}).get("role"))
                if ro.get("roleName") == "Auteur" for d in as_list(ro.get("doc"))
                if d.get("referentiel") == "sudoc" and "direction" in d.get("citation", "").lower() and d.get("ppn")]
        theses = []
        for d in docs[:self.max_theses]:
            r = requests.get(f"https://www.sudoc.fr/{d['ppn']}.xml", timeout=self.timeout)
            if r.status_code == 404:
                continue
            r.raise_for_status()
            soup = BeautifulSoup(r.text, 'lxml')
            tef = [sf.text.strip() for df in soup.find_all("datafield", tag="686")
                   if (df.find("subfield", code="2") is not None and df.find("subfield", code="2").text == "TEF")
                   for sf in df.find_all("subfield", code="a")]
            disciplines = [sf.text.strip() for df in soup.find_all("datafield", tag="328")
                           for sf in df.find_all("subfield", code="c")]
            theses.append({"tef": tef, "disciplines": disciplines})
        self.theses_read[ppn] = theses
        return theses

    def check_domain(self: object, ppn: str, notes: list):
        """
        (evidence, exclusion reason): evidence = 'these' (thesis in science or technology) or 'ingenieur' (notes);
        reason non-empty if the candidate is discarded:
        - theses classified only outside science (even if the notes say "chercheur");
        - otherwise, with require_evidence, neither a scientific thesis nor engineering evidence in the notes.
        Theses are read only when needed (no request when the notes are enough and
        check_theses is false)
        """
        engineer = engineer_evidence(notes)
        if not self.check_theses:
            if not self.require_evidence or engineer:
                return ("ingenieur" if engineer else None), None
            return None, NO_EVIDENCE_REASON
        theses = self.author_theses(ppn)
        codes = [c for t in theses for c in t["tef"]]
        if any(tef_scientific(c) for c in codes):
            return "these", None
        non_science = ("TEF " + ",".join(sorted(set(codes))) if codes
                       else no_patent_domain([x for t in theses for x in t["disciplines"]]))
        if non_science:
            return None, f"thesis {non_science}"
        if engineer:
            return "ingenieur", None
        if self.require_evidence:
            return None, NO_EVIDENCE_REASON
        return None, None

    def theses_domain(self: object, ppn: str):
        """
        exclusion reason if the candidate's theses are all outside science and technology, None otherwise:
        no scientific TEF class and (at least one TEF class, or a discipline of NO_PATENT_DOMAINS).
        Tested on the checked spring2026 sample: no correct IdRef discarded.
        """
        theses = self.author_theses(ppn)
        codes = [c for t in theses for c in t["tef"]]
        if any(tef_scientific(c) for c in codes):
            return None
        if codes:
            return "TEF " + ",".join(sorted(set(codes)))
        return no_patent_domain([x for t in theses for x in t["disciplines"]])

    def get_notes_from_idref_notice(self: object, soup):
        """general notes (field 300) of the record"""
        return [sf.text.strip() for df in soup.find_all("datafield") if df.attrs.get('tag') == '300'
                for sf in df.findAll("subfield") if sf.attrs.get('code') == 'a']

    def get_gender(self: object, soup):
        """Get gender from notice."""
        for datafield in soup.find_all("datafield"):
            if (datafield.attrs['tag'] == '120'):
                for subfield in datafield.findAll("subfield"):
                    if subfield.attrs['code'] == 'a':
                        subfield_value = subfield.text.strip()
                        if subfield_value == 'aa':
                            return 'F'
                        elif subfield_value == 'ba':
                            return 'M'
        return None
