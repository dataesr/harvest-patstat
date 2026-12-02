"""
Normalization of participant names (legal entities and natural persons).

Single module for name comparisons in the pipeline (p05b, p06, p07c, harmonization):
- repair_encoding, to_ascii, base: encoding repair, transliteration, lowercase without punctuation;
- normalize_pm: comparison key for legal entities (without legal forms or stop words);
- normalize_pp: comparison key for natural persons (without titles, sorted words);
- clean: legacy cleaning of text_functions.get_clean_name (lowercase, no accents or punctuation);
- remove_titles, initials, has_initials, is_multi_name, legal_forms_of_name;
- apply_replacements: ordered replacement table (data/replacements.csv).

The word lists (legal forms, stop words, titles) are in the data/ folder.
"""
import csv
import os
import re
import unicodedata

import pandas as pd
from unidecode import unidecode

DATA_DIR = os.path.join(os.path.dirname(__file__), "data")


def _word_list(file_name: str, column: str) -> list:
    with open(os.path.join(DATA_DIR, file_name), encoding="utf-8") as f:
        lines = [l for l in f if not l.startswith("#")]
    return [r[column] for r in csv.DictReader(lines) if r[column]]


TRANSLIT_AUTHS = {"CN", "JP", "KR", "TW", "HK", "RU", "UA", "SA", "EA", "IL", "TH", "VN"}
# offices that publish Latin names rewritten in Cyrillic and then transliterated back ("SHNEJDER EHLEKTRIK" for
# Schneider Electric): matched with the Latin spellings by similarity.phonetic_key
CYRILLIC_AUTHS = {"RU", "SU", "UA", "BY", "KZ", "EA"}

LEGAL_FORMS = set(_word_list("legal_forms.csv", "form"))
STOP_WORDS = set(_word_list("stop_words.csv", "word"))
# titles removed from person names ("Prof. Dr Heinrich Kappert" -> "Heinrich Kappert")
TITLES = set(_word_list("titles.csv", "title"))
# German umlauts: "Schäuble" and "Schaeuble" must match
GERMAN_UMLAUTS = str.maketrans({"ä": "ae", "ö": "oe", "ü": "ue", "Ä": "Ae", "Ö": "Oe", "Ü": "Ue", "ß": "ss"})

RE_NON_LATIN = re.compile("[^\u0000-ɏḀ-ỿ\\s]")
RE_ADDRESS = re.compile(r"\s*(@|c/o\b|\bc o\b).*$", flags=re.IGNORECASE)
RE_PUNCT = re.compile(r"[^a-z0-9\s]")
RE_SPACES = re.compile(r"\s+")
MULTI_NAME_SEPARATORS = [",", ";", "/", ",,"]
# patterns removed from names cleaned by clean() in p05b and p06 (leading titles, numbers "1)")
TITLE_PATTERNS = ["^dr ", "^mme ", " mme ", r"\d\)"]


def is_multiple(value) -> bool:
    """concatenated names or identifiers ("a,, b"): unusable as evidence or as donors"""
    return isinstance(value, str) and ",," in value


def repair_encoding(name: str) -> str:
    """'JÃ©RÃ´ME' -> 'JéRôME' (UTF-8 read as latin-1)"""
    if "Ã" in name or "Â" in name:
        try:
            return name.encode("latin-1").decode("utf-8")
        except (UnicodeEncodeError, UnicodeDecodeError):
            return name
    return name


def _ascii(name: str) -> str:
    return unidecode(repair_encoding(name).translate(GERMAN_UMLAUTS))


def _base(name: str) -> str:
    """lowercase, no accents, no punctuation; 's.a.s.' becomes 'sas'"""
    if not isinstance(name, str):
        return ""
    name = _ascii(name).lower()
    name = name.replace("&", " and ")
    name = re.sub(r"(?<=\b[a-z])\.(?=[a-z]\b)", "", name)
    name = re.sub(r"['’`]", " ", name)
    name = RE_PUNCT.sub(" ", name)
    name = RE_SPACES.sub(" ", name).strip()
    # joins consecutive single letters at the end of the name (legal forms): "s r l" -> "srl";
    # elsewhere they are often words ("a l energie")
    name = re.sub(r"\b(?:[a-z] )+[a-z]$", lambda m: m.group(0).replace(" ", ""), name)
    return name


# public names
to_ascii = _ascii
base = _base


def normalize_pm(name: str) -> str:
    tokens = [t for t in _base(name).split() if t not in LEGAL_FORMS and t not in STOP_WORDS]
    return " ".join(tokens)


def normalize_pp(name: str) -> str:
    """sorted tokens: the surname / first name order varies across offices"""
    if not isinstance(name, str):
        return ""
    name = RE_ADDRESS.sub("", name)
    # no joining of initials for persons: "J P Soyez" must keep its initials
    name = _ascii(name).lower().replace("-", " ")
    name = RE_SPACES.sub(" ", RE_PUNCT.sub(" ", name)).strip()
    return " ".join(sorted(t for t in name.split() if t not in TITLES and not t.isdigit()))


def is_non_latin(name: str) -> bool:
    return isinstance(name, str) and RE_NON_LATIN.search(name) is not None


def legal_forms_of_name(name: str) -> list:
    """legal forms found in the name, in order ("Airbus Operations S.A.S." -> ["sas"])"""
    return [t for t in _base(name).split() if t in LEGAL_FORMS]


# --- functions taken from steps p05b / p06 (a single implementation)

def _without_accents(text: str) -> str:
    return "".join(c for c in unicodedata.normalize("NFKD", text) if not unicodedata.combining(c))


ASCII_PUNCTUATION = "!\"#$%&'()*+,-./:;<=>?@[\\]^_`{|}~"


def clean(name: str, patterns_to_remove=()) -> str:
    """
    lowercase, no accents, ASCII punctuation replaced by spaces, patterns (regex) removed;
    same result as text_functions.get_clean_name
    """
    if not isinstance(name, str):
        return ""
    text = _without_accents(name.lower())
    text = re.sub("[" + re.escape(ASCII_PUNCTUATION) + "]", " ", text)
    text = RE_SPACES.sub(" ", text).strip()
    for pattern in patterns_to_remove:
        text = re.sub(pattern, "", text).strip()
    return text


def remove_titles(name: str) -> str:
    """removes titles (Dr, Prof., Mme...) and keeps the spelling of the rest of the name"""
    if not isinstance(name, str):
        return ""
    return " ".join(m for m in name.split() if _ascii(m).lower().strip(".,") not in TITLES)


def initials(name: str) -> list:
    """first letters of the words"""
    return [m[0] for m in name.split()] if isinstance(name, str) and name.strip() else []


def has_initials(name: str) -> bool:
    """at least one single-letter word ("J P Soyez")"""
    return isinstance(name, str) and any(len(m) == 1 for m in name.split())


def is_multi_name(name: str) -> bool:
    """several concatenated names: more than 2 parts for one of the separators , ; / ,,"""
    return isinstance(name, str) and any(len(name.split(s)) > 2 for s in MULTI_NAME_SEPARATORS)


# --- simple keys used for Levenshtein distances (p07c)

def ascii_lowercase(name: str) -> str:
    """'Société Générale' -> 'societe generale' (transliteration, lowercase, punctuation kept)"""
    return unidecode(name).lower()


def ascii_letters(name: str) -> str:
    """letters only, transliterated and lowercase: 'S.A. Total-Énergies' -> 'satotalenergies'"""
    return "".join(filter(str.isalpha, unidecode(name))).lower()


# --- replacement table (encoding repairs, stray characters)

def load_replacements(path: str = None) -> pd.DataFrame:
    """ordered table (order, pattern, replacement, regex, category, source_line); the order of application matters"""
    path = path or os.path.join(DATA_DIR, "replacements.csv")
    table = pd.read_csv(path, sep="\t", dtype=str, keep_default_na=False, quoting=csv.QUOTE_NONE)
    table["order"] = table["order"].astype(int)
    table["regex"] = table["regex"] == "1"
    return table.sort_values("order").reset_index(drop=True)


def _decode(text: str) -> str:
    """escape sequences of the table (\\t, \\x92, \\u0301...) -> characters"""
    return text.encode("latin-1", "backslashreplace").decode("unicode_escape") if "\\" in text else text


def apply_replacements(series: pd.Series, table: pd.DataFrame = None) -> pd.Series:
    """applies the replacements to a column of names, in the order of the table"""
    table = load_replacements() if table is None else table
    series = series.copy()
    for pattern, replacement, regex in zip(table["pattern"], table["replacement"], table["regex"]):
        if regex:
            # regex pattern and replacement used as is (\b, \s, \1 keep their meaning)
            series = series.str.replace(pattern, replacement, regex=True)
        else:
            series = series.str.replace(_decode(pattern), _decode(replacement), regex=False)
    return series
