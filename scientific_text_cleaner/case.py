"""
Restores the case of titles written entirely in capitals (70 % of patent titles):
"PROCEDE UTILISANT DES MESURES DE PUISSANCES POUR DETERMINER DES DONNEES"
-> "Procédé utilisant des mesures de puissances pour déterminer des données".

Each word is looked up (without accents, in lowercase) in a vocabulary built from the mixed-case texts
of the same language (abstracts, titles): data/vocabulary_<language>.tsv.gz
(scripts/build_vocabulary.py). For each word, the vocabulary gives its most frequent form:
- lowercase, with its accents ("donnees" -> "données");
- acronym, if it is written in capitals in the mixed-case texts ("adn" -> "ADN", "led" -> "LED");
- capitalized, if it has a capital in mid-sentence (proper noun: "paris" -> "Paris").
Unknown words: acronym if they are short without a vowel or contain a digit, lowercase otherwise.
The first letter of the title is capitalized.
"""
import csv
import gzip
import os
import re
import unicodedata
from functools import lru_cache

DATA_DIR = os.path.join(os.path.dirname(__file__), "data")
RE_WORD = re.compile(r"[^\W_]+(?:['’][^\W_]+)?", re.UNICODE)
ROMAN_NUMERALS = re.compile(r"^(?=[IVXLC]{1,6}$)C{0,3}(XC|XL|L?X{0,3})(IX|IV|V?I{0,3})$")
ELISIONS = {"l", "d", "j", "m", "n", "s", "t", "c", "qu", "jusqu", "lorsqu", "puisqu", "quoiqu"}


def word_key(word: str) -> str:
    return "".join(c for c in unicodedata.normalize("NFD", word.lower()) if not unicodedata.combining(c))


def is_all_caps(text: str, min_letters: int = 4) -> bool:
    letters = [c for c in text if c.isalpha()]
    return len(letters) >= min_letters and not any(c.islower() for c in letters)


@lru_cache(maxsize=4)
def vocabulary(language: str) -> dict:
    path = os.path.join(DATA_DIR, f"vocabulary_{language}.tsv.gz")
    if not os.path.exists(path):
        return {}
    voc = {}
    with gzip.open(path, "rt", encoding="utf-8") as f:
        for r in csv.DictReader(f, delimiter="\t"):
            voc[r["key"]] = (r["form"], r["kind"])
    return voc


# French titles: "A" is almost always the preposition
FORCED = {"fr": {"a": "à"}}


def _word(word: str, voc: dict, language: str = "fr") -> str:
    forced = FORCED.get(language, {}).get(word_key(word))
    if forced:
        return forced
    if any(c.isdigit() for c in word):
        return word                                  # CO2, A320, 5G, COVID19
    if ROMAN_NUMERALS.match(word):
        return word                                  # II, IV
    entry = voc.get(word_key(word))
    if entry:
        form, kind = entry
        return form if kind != "lowercase" else form.lower()
    vowels = sum(c in "AEIOUYÀÂÉÈÊËÎÏÔÛÙÜ" for c in word.upper())
    if len(word) <= 4 and (vowels == 0 or len(word) <= 2 and word.upper() not in {"A", "AU", "DE", "LE", "LA", "EN",
                                                                                   "ET", "OF", "IN", "ON", "TO",
                                                                                   "OR", "BY", "AN", "IS", "AT"}):
        return word                                  # probable acronym: IHM, RF, PCB
    return word.lower()


def restore_case(title: str, language: str = "fr") -> str:
    """all-caps title -> sentence case; any other text is returned unchanged"""
    if not isinstance(title, str) or not is_all_caps(title):
        return title
    voc = vocabulary(language)

    def replace(m):
        word = m.group(0)
        # elision: D'ENERGIE -> d'énergie
        parts = re.split(r"(['’])", word, maxsplit=1)
        if len(parts) == 3 and word_key(parts[0]) in ELISIONS:
            return parts[0].lower() + parts[1] + _word(parts[2], voc, language)
        return _word(word, voc, language)

    res = RE_WORD.sub(replace, title)
    res = re.sub(r"\b(?:I\.\s?E|E\.\s?G)\.", lambda m: m.group(0).lower(), res, flags=re.I)  # i.e., e.g.
    # first letter of the title in capitals
    m = re.search(r"[^\W\d_]", res)
    if m and res[m.start()].islower():
        res = res[:m.start()] + res[m.start()].upper() + res[m.start() + 1:]
    return res


# --- spaces lost around the italic tags of the sources ("ofJacobaea maritima", "inEnterobacteriaceae")
RE_GLUED = re.compile(r"\b([a-z]{2,})([A-Z][a-z]{2,})\b")
RE_LATIN_GLUED = re.compile(r"\b(In|Ex)(Vitro|Vivo|Situ|Silico|Utero)(?=[A-Z]|\b)|\b(In|Ex) (Vitro|Vivo|Situ|Silico|Utero)(?=[A-Z])")


def split_glued_words(text: str, language: str = "en") -> str:
    """
    "oil ofJacobaea" -> "oil of Jacobaea": a lowercase word glued to a capitalized word is only split
    if the first part is a common vocabulary word and the whole is not one;
    names deliberately written as one word (WarpMap, iTreg, GaAs, SteatoTest) are left untouched
    """
    voc = vocabulary(language)
    if not voc:
        return text

    def split(m):
        start, end = m.group(1), m.group(2)
        entry = voc.get(start)
        if entry and entry[1] == "lowercase" and m.group(0).lower() not in voc and len(start) >= 2:
            return f"{start} {end}"
        return m.group(0)

    text = RE_GLUED.sub(split, text)
    return RE_LATIN_GLUED.sub(lambda m: f"{m.group(1) or m.group(3)} {m.group(2) or m.group(4)} ", text)
