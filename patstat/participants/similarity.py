"""
Similarity scores between names and compatibility of initials.
"""
import re

from rapidfuzz import fuzz


THRESHOLD_PM = 92
THRESHOLD_PP = 90
CONSISTENCY_THRESHOLD = 90
TRANSLIT_THRESHOLD = 70
TRANSLIT_GAP = 5
# names seen only in Cyrillic offices (CYRILLIC_AUTHS): phonetic key
PHONETIC_THRESHOLD = 80
PHONETIC_GAP = 15
PHONETIC_MIN_LENGTH = 3

# Russian spellings of Latin names: "ehl" (э), "kh" (х), "zh" / "dzh" (ж, дж), "j" (й), "ya" / "ja" (я)...;
# Z: the "soft j / g" sound, common to both spellings
_CYRILLIC_RULES = [("shch", "sh"), ("dzh", "Z"), ("zh", "Z"), ("ehl", "el"), ("eh", "e"), ("kh", "h"),
                      ("ch", "tsh"), ("ts", "s"), ("z", "s"), ("yu", "u"), ("ju", "u"), ("ya", "a"), ("ja", "a"),
                      ("j", "i"), ("y", "i")]
# Latin spellings reduced to the same sounds ("technique" -> "teknik", "michelin" -> "mishelin", "gemalto" -> "Zemalto")
_LATIN_RULES = [("sch", "sh"), (re.compile(r"ch(?=[^aeiouy]|$)"), "k"), ("ch", "sh"), ("ph", "f"), ("th", "t"),
                 ("qu", "k"), ("ck", "k"), ("ge", "Ze"), ("gi", "Zi"), ("ce", "se"), ("ci", "si"), ("c", "k"),
                 ("x", "ks"), ("w", "v"), ("z", "s"), ("ou", "u"), ("oo", "u"), ("j", "Z"), ("y", "i")]
# legal forms and small words, in Russian and Latin spelling (the usual forms are already removed
# by normalize_pm on the Latin side)
_IGNORED_WORDS = {
    "ehnd", "end", "and", "und", "et", "dze", "the", "of", "de", "la", "le", "du", "des", "eh", "e", "i", "ko", "co",
    "kompani", "kompaniya", "company", "korporejshn", "korporehjshn", "korporejshen", "korporehjshen", "korporeshn",
    "corporation", "korp", "corp", "ink", "inc", "limitid", "limited", "ltd", "gmbkh", "gmbh", "sosete", "societe",
    "anonim", "anonyme", "ehlelsi", "elelsi", "llc", "pielsi", "plc", "kabusiki", "kabushiki", "kajsya", "kajsja",
    "kaisha", "kaisya", "aktsiengezellshaft", "aktiengesellschaft", "ag", "sa", "sas", "bv", "nv", "kg", "se",
}


def phonetic_key(name: str, cyrillic: bool, pm: bool = True) -> str:
    """
    consonant skeleton of an already normalized name (ascii lowercase): "shnejder ehlektrik ehndjustri" (Russian
    spelling) and "schneider electric industries" give "sndr lktrk ndstr(s)"; the words of a person are
    sorted (the surname / first name order varies)
    """
    words = name.split()
    if pm:
        words = [m for m in words if m not in _IGNORED_WORDS]
    s = " ".join(words)
    for a, b in (_CYRILLIC_RULES if cyrillic else _LATIN_RULES):
        s = a.sub(b, s) if isinstance(a, re.Pattern) else s.replace(a, b)
    s = s.replace("h", "")
    s = re.sub(r"(.)\1+", r"\1", s)
    s = re.sub(r"[aeiou]", "", s)
    words = s.split()
    return " ".join(words if pm else sorted(words))


def phonetic_score(cyrillic_name: str, latin_name: str, pm: bool = True) -> float:
    """similarity of the phonetic keys; 0 if one is too short to be discriminating ("reno" / "renault")"""
    # without spaces: the apostrophe of the soft sign splits words ("zhemal to")
    a = phonetic_key(cyrillic_name, True, pm).replace(" ", "")
    b = phonetic_key(latin_name, False, pm).replace(" ", "")
    if len(a) < PHONETIC_MIN_LENGTH or len(b) < PHONETIC_MIN_LENGTH:
        return 0.0
    return fuzz.ratio(a, b)


def _word_ratio(x: str, y: str, initials: bool) -> float:
    if initials and (len(x) == 1 or len(y) == 1) and x[0] == y[0]:
        return 100.0
    return fuzz.ratio(x, y)


def score_pp(a: str, b: str, initials: bool = False) -> float:
    """
    word-by-word similarity: each word is paired with its closest match in the other name,
    which handles variants that change the alphabetical order ("valter vifian" / "vifian walter");
    with initials=True, a single letter matches the first name that starts with it ("h kuhlau" / "hassan koulouh")
    """
    ta, tb = a.split(), b.split()
    if not ta or not tb:
        return 0.0
    pairs = sorted(((_word_ratio(x, y, initials), i, j) for i, x in enumerate(ta) for j, y in enumerate(tb)),
                   reverse=True)
    taken_a, taken_b, total = set(), set(), 0.0
    for s, i, j in pairs:
        if i not in taken_a and j not in taken_b:
            taken_a.add(i)
            taken_b.add(j)
            total += s * (len(ta[i]) + len(tb[j]))
    aligned = total / (sum(map(len, ta)) + sum(map(len, tb)))
    return max(aligned, fuzz.token_sort_ratio(a, b))


def compatible_initials(a: str, b: str) -> bool:
    """
    "j p soyez" and "jean paul soyez": the long words of the shorter name are found in the other one,
    its single letters match the initial of a remaining word.
    """
    ta, tb = a.split(), b.split()
    if len(ta) > len(tb):
        ta, tb = tb, ta
    if len(ta) == len(tb) and all(len(t) > 1 for t in ta):
        return False
    remaining = list(tb)
    long_words = [t for t in ta if len(t) > 1]
    if not long_words:
        return False
    for t in long_words:
        candidate = next((r for r in remaining if r == t or (len(t) > 3 and fuzz.ratio(r, t) >= 90)), None)
        if candidate is None:
            return False
        remaining.remove(candidate)
    for t in ta:
        if len(t) == 1:
            candidate = next((r for r in remaining if r[0] == t), None)
            if candidate is None:
                return False
            remaining.remove(candidate)
    return True
