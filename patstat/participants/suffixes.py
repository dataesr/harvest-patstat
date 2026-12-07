"""
"- ACRONYM" suffixes of legal-entity names: should they be removed before choosing the reference name?

"COMMISSARIAT A L'ENERGIE ATOMIQUE - CEA" must become "Commissariat à l'Energie Atomique", but "F-REG",
"BIO-RAD" or "WABTEC HAUTS-DE-FRANCE" must not be cut. The decision relies on the names that really exist:
- Sirene names (history of the legal units: name and usual name);
- Paysage names (usual, official, English name, acronyms, other names).

Rule, for a name "start - suffix":
- the full name exists -> kept;
- the start exists, behind a dash surrounded by spaces or an en / em dash ("CNRS - DIRE") and with at least
  START_LENGTH letters or digits -> cut; after a glued hyphen, the start is often another company
  ("KUHN-AUDUREAU", "EURO-LOCKS", "UNIVERSITE DE FRANCE-COMTE") and does not count;
- otherwise, cut only if the suffix is an acronym of the start (letters found in order, at least half of them on
  word initials: "ARMINES", "SOFRADIR", "TBD"); "Paris - SUD", "F-REG", "BIO-RAD" are kept.
"""
import re

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from patstat.participants.formatting import RE_ACRONYM_SUFFIX, RE_PARENTHESIS
from patstat.participants.names import LEGAL_FORMS, _ascii

SIRENE_COLUMNS = ["denominationUniteLegale", "denominationUsuelle1UniteLegale"]
RE_NON_ALNUM = re.compile(r"[^a-z0-9]+")
# minimum length (letters and digits) of the start of a name for its presence in Sirene or Paysage to count
START_LENGTH = 4


def register_key(name: str) -> str:
    """ASCII lowercase, letters and digits separated by a space (same computation as on Sirene, vectorized)"""
    if not isinstance(name, str):
        return ""
    return RE_NON_ALNUM.sub(" ", _ascii(name).lower()).strip()


def key_variants(name: str) -> set:
    """key of the name, with and without legal forms ("TECHNI BRUME DIFFUSION SARL" / Sirene "TECHNI BRUME
    DIFFUSION")"""
    key = register_key(name)
    without = " ".join(t for t in key.split() if t not in LEGAL_FORMS)
    return {k for k in (key, without) if k}


def split_name(name: str):
    """(name without parentheses, start, suffix, separated) if the name ends with "- ACRONYM", otherwise None;
    separated: dash surrounded by at least one space, or en / em dash ("CNRS - DIRE", "CNRS—DIRE"), as opposed to the
    glued hyphen ("KUHN-AUDUREAU")"""
    if not isinstance(name, str):
        return None
    base = RE_PARENTHESIS.sub("", name).strip()
    m = RE_ACRONYM_SUFFIX.search(base)
    if not m or not base[:m.start()].strip():
        return None
    dash = m.group(0).strip()
    separated = dash[0] in "–—" or m.group(0) != m.group(0).lstrip() or dash[1:2].isspace()
    return base, base[:m.start()].strip(), dash.strip(" -–—"), separated


def is_acronym(suffix: str, start: str) -> bool:
    """
    "ARMINES" / "Association pour la Recherche et le Développement des Méthodes et Processus Industriels":
    letters of the acronym found in order, the first one at the initial of the name, and at least half of them on
    word initials ("ETIENNE" is not an acronym of "Ecole Nationale d'Ingénieur de Saint")
    """
    letters = register_key(suffix).replace(" ", "")
    words = register_key(start).split()
    text = "".join(words)
    if len(letters) < 2 or not text or letters[0] != text[0]:
        return False
    initials, pos = set(), 0
    for w in words:
        initials.add(pos)
        pos += len(w)
    # best[i]: largest number of initials used to place the first i letters of the acronym (None: impossible);
    # the first letter is placed at the start of the name
    best = [1] + [None] * (len(letters) - 1)
    for j in range(1, len(text)):
        for i in range(len(letters) - 1, 0, -1):
            if text[j] == letters[i] and best[i - 1] is not None:
                score = best[i - 1] + (j in initials)
                if best[i] is None or score > best[i]:
                    best[i] = score
    return best[-1] is not None and 2 * best[-1] >= len(letters)


def known_names(names, sirene_path: str = None, paysage_names: dict = None) -> set:
    """keys (register_key) of the full names and starts that exist in Sirene or in Paysage"""
    searched = set()
    for name in names:
        s = split_name(name)
        if s:
            searched |= key_variants(s[0]) | key_variants(s[1])
    known = set()
    if paysage_names:
        # the Paysage names are normalized by normalize_pm: same characters, legal forms removed
        known |= {k for names_ in paysage_names.values() for n in names_ for k in key_variants(n)} & searched
    if sirene_path and searched:
        values = pa.array(sorted(searched))
        file = pq.ParquetFile(sirene_path)
        columns = [c for c in SIRENE_COLUMNS if c in file.schema_arrow.names]
        for batch in file.iter_batches(batch_size=2_000_000, columns=columns):
            for col in batch.columns:
                col = pc.drop_null(col.cast(pa.string()))
                is_ascii = pc.string_is_ascii(col)
                # ASCII names: vectorized computation; accented names (few): same computation as register_key
                text = pc.filter(col, is_ascii)
                key = pc.utf8_trim_whitespace(pc.replace_substring_regex(
                    pc.utf8_lower(text), RE_NON_ALNUM.pattern, " "))
                known.update(v for v in pc.filter(key, pc.is_in(key, value_set=values)).to_pylist() if v)
                accented = {register_key(n) for n in pc.filter(col, pc.invert(is_ascii)).to_pylist()}
                known |= accented & searched
    return known


def cut(name: str, known: set) -> bool:
    """True if the "- ACRONYM" suffix of name must be removed (see the rule at the top of the module)"""
    s = split_name(name)
    if s is None:
        return False
    base, start, suffix, separated = s
    if key_variants(base) & known:
        return False
    # the start only counts behind a real separator (after a glued hyphen, it is often another company or the
    # parent company: "KUHN-AUDUREAU", "EURO-LOCKS", "UNIVERSITE DE FRANCE-COMTE") and if it is not too short
    # ("I", "ST" exist in Sirene by chance)
    if separated and any(len(k.replace(" ", "")) >= START_LENGTH for k in key_variants(start) & known):
        return True
    return is_acronym(suffix, start)


def cut_decisions(names, sirene_path: str = None, paysage_names: dict = None) -> dict:
    """name -> True (suffix removed) / False (name kept whole), for the names that end with "- ACRONYM\""""
    names = {n for n in names if split_name(n)}
    known = known_names(names, sirene_path, paysage_names)
    return {n: cut(n, known) for n in names}
