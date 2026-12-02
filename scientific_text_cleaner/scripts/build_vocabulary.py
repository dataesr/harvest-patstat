"""
Case-restoration vocabulary (scientific_text_cleaner/data/vocabulary_<language>.tsv.gz) built from mixed-case
texts: patent abstracts and titles (families.csv: abstract_fr/en, title_fr/en) and publication titles
(publi_oa.csv, English).

For each word (key without accents, in lowercase), its spellings outside the start of a sentence are counted:
- lowercase ("données"), acronym (all in capitals, 2 letters or more: "ADN"), capitalized ("Paris");
the spelling kept is the most frequent one (titles count 10 times more than abstracts); an acronym or a
capitalized form must account for at least 60 % of the uses; an ambiguous word keeps the unaccented form if it
accounts for at least 30 % of the lowercase uses (places / placés).

usage: from scientific_text_cleaner.scripts.build_vocabulary import build
       build("families.csv", "publi_oa.csv")  # publi_oa.csv optional
"""
import csv
import gzip
import os
import re
import sys
from collections import Counter, defaultdict

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
from scientific_text_cleaner.case import word_key  # noqa: E402
from scientific_text_cleaner.entities import decode_entities, repair_mojibake  # noqa: E402

DATA_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data")
RE_WORD = re.compile(r"[^\W\d_]+", re.UNICODE)
RE_SENTENCE = re.compile(r"(?:^|[.!?:;•]\s+|\(\s*)")
MAJORITY_THRESHOLD = 0.6
UNACCENTED_THRESHOLD = 0.3
MIN_USES = 2


def count_spellings(texts, counters, weight: int = 1):
    for t in texts:
        if not isinstance(t, str) or not re.search("[a-zà-ÿ]", t):
            continue                                  # all-caps texts: no case information
        t = repair_mojibake(decode_entities(re.sub(r"<[^>]+>", " ", t)))
        starts = {m.end() for m in RE_SENTENCE.finditer(t)}
        for m in RE_WORD.finditer(t):
            if m.start() in starts:
                continue                              # start of sentence: case not informative
            word = m.group(0)
            counters[word_key(word)][word] += weight


def choose_form(spellings: Counter) -> tuple:
    total = sum(spellings.values())
    acronyms = Counter({g: n for g, n in spellings.items() if len(g) >= 2 and g.isupper()})
    capitalized = Counter({g: n for g, n in spellings.items() if g[0].isupper() and not g.isupper()})
    lowercase = Counter({g: n for g, n in spellings.items() if g.islower()})
    if sum(acronyms.values()) >= MAJORITY_THRESHOLD * total:
        return acronyms.most_common(1)[0][0], "acronym"
    if sum(capitalized.values()) >= MAJORITY_THRESHOLD * total:
        return capitalized.most_common(1)[0][0], "capitalized"
    if lowercase:
        key = word_key(next(iter(spellings)))
        n_lower = sum(lowercase.values())
        # ambiguous word (places / placés): unaccented as soon as this form is common
        if lowercase.get(key, 0) >= UNACCENTED_THRESHOLD * n_lower:
            return key, "lowercase"
        return lowercase.most_common(1)[0][0], "lowercase"
    return spellings.most_common(1)[0][0].lower(), "lowercase"


def write_vocabulary(counters, language):
    os.makedirs(DATA_DIR, exist_ok=True)
    path = os.path.join(DATA_DIR, f"vocabulary_{language}.tsv.gz")
    n = 0
    with gzip.open(path, "wt", encoding="utf-8", newline="") as f:
        w = csv.writer(f, delimiter="\t")
        w.writerow(["key", "form", "kind", "uses"])
        for k in sorted(counters):
            spellings = counters[k]
            if sum(spellings.values()) < MIN_USES:
                continue
            form, kind = choose_form(spellings)
            w.writerow([k, form, kind, sum(spellings.values())])
            n += 1
    print(path, n, "words")



def build(families_path, oa_path=None):
    """fr and en vocabularies from families.csv (and the titles of publi_oa.csv for English)"""
    families = pd.read_csv(families_path, sep="|", dtype=str,
                           usecols=["title_en", "title_fr", "abstract_en", "abstract_fr"])
    for language in ["fr", "en"]:
        counters = defaultdict(Counter)
        count_spellings(families[f"abstract_{language}"], counters)
        # titles weigh more: case is restored for titles (nouns rather than participles: places / placés)
        count_spellings(families[f"title_{language}"], counters, weight=10)
        if language == "en" and oa_path:
            oa = pd.read_csv(oa_path, sep="|", dtype=str, usecols=["doi", "title"]).drop_duplicates("doi")
            count_spellings(oa["title"], counters, weight=10)
        write_vocabulary(counters, language)
