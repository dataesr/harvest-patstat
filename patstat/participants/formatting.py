"""
Formatting of displayed names (case, accents, legal forms, acronyms).
"""
import re
from collections import defaultdict

import pandas as pd

from patstat.participants.names import STOP_WORDS, RE_ADDRESS, TITLES, _ascii, _base, repair_encoding


CASED_FORMS = {"gmbh": "GmbH", "mbh": "mbH", "ag": "AG", "kg": "KG", "kgaa": "KGaA", "ohg": "OHG", "se": "SE",
                "sa": "SA", "sas": "SAS", "sasu": "SASU", "sarl": "SARL", "eurl": "EURL", "snc": "SNC", "sca": "SCA",
                "gie": "GIE", "inc": "Inc", "llc": "LLC", "llp": "LLP", "ltd": "Ltd", "plc": "PLC", "corp": "Corp",
                "co": "Co", "bv": "BV", "nv": "NV", "ab": "AB", "as": "AS", "asa": "ASA", "aps": "ApS", "oy": "Oy",
                "oyj": "Oyj", "spa": "SpA", "srl": "Srl", "sl": "SL", "slu": "SLU", "kk": "KK", "pty": "Pty",
                "ip": "IP", "r&d": "R&D"}
SMALL_WORDS = {"de", "du", "des", "la", "le", "les", "et", "en", "aux", "au", "à", "a", "sur", "pour", "par",
               "and", "of", "the", "for", "und", "für", "fuer", "der", "die", "das", "von", "van", "voor", "y", "del",
               "e", "di", "da", "do", "dos"}
RE_WORDS = re.compile(r"([^\s\-'’,+/&().]+)")
RE_ACRONYM_SUFFIX = re.compile(r"\s*[-–—]\s*[A-Z0-9]{2,8}\s*$")
RE_PARENTHESIS = re.compile(r"\s*\([^)]*\)")
RE_NUMBER = re.compile(r"^\s*\d+[.)]?\s+")


def _accent_count(text: str) -> int:
    return sum(1 for ch in text if ord(ch) > 127)


def _word_class(name: str) -> str:
    """key of a spelling: without accents, case, punctuation or word order"""
    return " ".join(sorted(_base(name.replace("-", " ")).split()))


def _transfer_accents(base: str, variants: list) -> str:
    """takes, word by word, the accents found in another spelling of the same name ("Sieges" -> "Sièges")"""
    accented = {}
    for v in variants:
        for word in RE_WORDS.findall(v):
            key = _ascii(word).lower()
            if _accent_count(word) > _accent_count(accented.get(key, "")) and len(word) == len(key):
                accented[key] = word

    def replace(m):
        word = m.group(1)
        model = accented.get(_ascii(word).lower())
        if model is None or len(model) != len(word) or _accent_count(word) >= _accent_count(model):
            return word
        return "".join(a.upper() if b.isupper() else a.lower() for a, b in zip(model, word))

    return RE_WORDS.sub(replace, base)


def _capitalize(word: str) -> str:
    """'JÉRÔME-BENOÎT' -> 'Jérôme-Benoît', "L'HUILLERY" -> 'L’Huillery'"""
    return re.sub(r"[^\W\d_]+", lambda m: m.group(0).capitalize(), word.lower())


def _uniform_case(text: str) -> bool:
    letters = [ch for ch in text if ch.isalpha()]
    return not letters or all(ch.isupper() for ch in letters) or all(ch.islower() for ch in letters)


def format_pp(source_name: str, corrected_name: str, surnames: set) -> tuple:
    """
    source name of a natural person -> (words in the order "Surname First names", nb of initials, has a comma)
    the order comes from the comma ("SURNAME, First name"), otherwise from the capitalized words in a mixed-case
    name, otherwise from the surnames seen with a comma in the cluster, otherwise from the corrected name
    """
    name = RE_ADDRESS.sub("", repair_encoding(source_name)).strip()
    name = RE_NUMBER.sub("", name).replace("`", "'").replace("’", "'")
    # lost characters replaced by "?": taken from the corrected name when it matches
    if "?" in name and isinstance(corrected_name, str):
        for word in re.findall(r"\S*\?\S*", name):
            pattern = re.compile("^" + re.escape(word).replace(r"\?", ".") + "$", flags=re.IGNORECASE)
            replacement = next((m for m in corrected_name.split() if pattern.match(m)), None)
            if replacement:
                name = name.replace(word, replacement, 1)

    def words(text):
        return [m for m in re.split(r"[\s,]+", text.strip()) if m and _base(m) not in TITLES and _base(m)]

    comma = "," in name
    if comma:
        surname, first_names = name.split(",", 1)
        order = words(surname) + words(first_names)
    else:
        all_words = words(name)
        capitals = [m for m in all_words if len(m) > 1 and m.isupper()]
        if capitals and len(capitals) < len(all_words):
            order = capitals + [m for m in all_words if m not in capitals]
        elif any(_base(m) in surnames for m in all_words):
            order = [m for m in all_words if _base(m) in surnames] + [m for m in all_words if _base(m) not in surnames]
        elif isinstance(corrected_name, str):
            rank = {_base(m): i for i, m in enumerate(corrected_name.split())}
            order = sorted(all_words, key=lambda m: rank.get(_base(m), len(rank)))
        else:
            order = all_words
    order = [m.rstrip(".") for m in order if m.rstrip(".")]
    # repeated words ("RUBIANO FONSECA, ASTRID ASTRID")
    order = [m for i, m in enumerate(order) if i == 0 or _base(m) != _base(order[i - 1])]
    initials = sum(1 for m in order if len(_base(m).replace(" ", "")) == 1)
    return order, initials, comma


def _case_chunk(chunk: str, first: bool) -> str:
    end = chunk[len(chunk.rstrip(".,")):]
    word = chunk[:len(chunk) - len(end)] if end else chunk
    key = _ascii(word).lower()
    if key in CASED_FORMS:
        return CASED_FORMS[key] + end
    if not first and key == "fuer":
        return "für" + end
    if not first and key in SMALL_WORDS:
        return word.lower() + end
    if len(key) == 1:
        return word.upper() + end
    if re.fullmatch(r"(?:[A-Za-z]\.)+[A-Za-z]?", chunk):
        return chunk.upper()
    if "'" in word or "’" in word:
        before, after = re.split(r"['’]", word, maxsplit=1)
        if before.lower() in ("d", "l") and not first:
            return before.lower() + "’" + _capitalize(after) + end
        return _capitalize(before) + "’" + _capitalize(after) + end
    return _capitalize(word) + end


def format_pm(name: str) -> str:
    """case of a company name written all in capitals or all in lowercase ("ARKEMA FRANCE" -> "Arkema France")"""
    if not _uniform_case(name):
        # "Renault s.a.s" -> "Renault S.A.S", "Continental Automotive Gmbh" -> "Continental Automotive GmbH"
        words = name.split()
        for i, word in enumerate(words):
            key = _ascii(word).lower().replace(".", "")
            if i > 0 and key in CASED_FORMS and key not in ("as", "se", "co", "ip"):
                acronym = re.fullmatch(r"(?:[A-Za-z]\.)+[A-Za-z]?", _ascii(word))
                words[i] = word.upper() if acronym else CASED_FORMS[key] + ("." if word.endswith(".") else "")
        name = " ".join(words)
        # "Faurecia Sièges D'Automobile" -> "Faurecia Sièges d’Automobile"
        return re.sub(r"(?<=\s)([DL])['’](?=\w)", lambda m: m.group(1).lower() + "’", name).replace("'", "’")
    output = []
    for i, word in enumerate(name.split()):
        chunks = re.split(r"([+/])", word)
        output.append("".join(m if m in "+/" else _case_chunk(m, i == 0 and k == 0)
                              for k, m in enumerate(chunks)))
    return " ".join(output)


def _vocabulary(names: pd.Series) -> dict:
    """
    most frequent spelling of each word in names written in mixed case ("knds" -> "KNDS");
    to be built on the original names (name_source, name_corrected), not on already formatted names
    """
    counts = defaultdict(lambda: defaultdict(int))
    for name, n in names[~names.apply(_uniform_case)].value_counts().items():
        for word in name.replace("'", "’").split():
            counts[_ascii(word).lower()][word] += n
    vocabulary = {}
    for key, forms in counts.items():
        best = max(forms, key=forms.get)
        # accented spellings come first if they are not marginal ("Systemes" / "Systèmes")
        accented = {f: n for f, n in forms.items() if _accent_count(f) > 0}
        if accented and max(accented.values()) >= 0.2 * forms[best]:
            best = max(accented, key=accented.get)
        vocabulary[key] = best
    return vocabulary


RE_ROMAN = re.compile(r"(?=[IVX]+$)X{0,3}(IX|IV|V?I{0,3})", flags=re.IGNORECASE)


def format_denomination(name: str, vocabulary: dict) -> str:
    """
    name in capitals or in lowercase (Sirene denomination, corrected name typed in capitals) formatted like
    the harmonized names: title case and legal forms (format_pm), then spelling of the words in the harmonized
    names: acronyms and internal capitals ("KNDS", "STMicroelectronics"), accents ("Société")
    """
    # Sirene writes elisions with a space: "FAURECIA SIEGES D AUTOMOBILE"
    name = re.sub(r"\b([DL])\s+(?=[AEIOUYHÀÂÉÈÊÎÔ]\w)", r"\1’", name, flags=re.IGNORECASE)
    originals = name.replace("'", "’").split()
    words = format_pm(name).replace("'", "’").split()
    if len(words) != len(originals):
        originals = words
    output = []
    for i, (word, original) in enumerate(zip(words, originals)):
        elision = re.match(r"([dl]’)(.+)", word, flags=re.IGNORECASE)
        if elision:
            # "l’Etude": lowercase article (capitalized at the start of the name), next word handled alone
            rest = format_denomination(elision.group(2), vocabulary)
            article = elision.group(1).lower()
            output.append((article.capitalize() if i == 0 else article) + rest[0].upper() + rest[1:])
            continue
        form = vocabulary.get(_ascii(word).lower())
        if len(_ascii(word)) == 1:
            # single letter (initial): as is, no "a" -> "à"
            output.append(original.upper() if original.isupper() else word)
        elif RE_ROMAN.fullmatch(word):
            output.append(word.upper())
        elif form is None:
            # probable acronym: short word in capitals missing from the harmonized names ("EDMA", "ADV")
            short = original.isupper() and len(original) <= 4 and original.replace("&", "").isalpha()
            output.append(original if short and original.lower() not in SMALL_WORDS | STOP_WORDS else word)
        elif _accent_count(form) < _accent_count(word):
            output.append(word)
        elif i > 0 and form.lower() in SMALL_WORDS:
            output.append(form.lower())
        elif any(c.isupper() for c in form[1:]):
            output.append(form[0].upper() + form[1:] if i == 0 else form)
        else:
            # accents from the vocabulary, case of the formatted word
            output.append(form[0].upper() + form[1:].lower() if word[:1].isupper() else form.lower())
    return " ".join(output).replace("'", "’")
