"""
Cleaning profiles by field type.

- title          : entities, mojibake, markup, LaTeX, Unicode, chemical formulas, dashes, spaces;
                   with a language: case restored for all-caps titles;
- patent_title   : title + repair of damaged INPI titles ("<SUP2/>? <SUB2/>?2?…", "CO <NS1:SUB>2</NS1:SUB>");
- abstract       : like title, keeping paragraphs and lists (line breaks);
- name           : authors, journals, institutions: entities, mojibake, tags, Unicode, spaces;
- identifier     : DOI, ISSN, codes, volumes: only leading and trailing spaces removed.

Safeguard: if the result lost digits or more than 40 % of its length compared with the simply decoded text,
that decoded text (without tags) is returned.
"""
import logging
import re

from scientific_text_cleaner.markup import remove_tags
from scientific_text_cleaner.case import restore_case, split_glued_words
from scientific_text_cleaner.chemistry import formulas_to_subscripts
from scientific_text_cleaner.corrections import correct
from scientific_text_cleaner.entities import decode_entities, repair_mojibake
from scientific_text_cleaner.latex import convert_latex
from scientific_text_cleaner.typography import spaces, normalize_unicode, dashes

logger = logging.getLogger(__name__)

PROFILES = ("title", "patent_title", "abstract", "name", "identifier")
RE_SIMPLE_TAG = re.compile(r"</?[A-Za-z][\w:.\-]*(?:\s[^<>]*)?/?>")
# INPI titles: "<SUP2/>? <SUB2/>?2?NOBLE METAL-PROMOTED INO <NS1:SUB>3</NS1:SUB>?CATALYST"
RE_DAMAGED_PATENT = re.compile(r"^(?:<SU[BP]\d/>\??\s*)+(?:\d+\?)?")
RE_NS_SUB = re.compile(r"\s*<NS\d+:(SUB|SUP)>\s*([^<]*?)\s*</NS\d+:\1>\s*\??", re.I)
RE_BULLET = re.compile(r"\s*[•●▪◦]\s*")
RE_JP_KEYWORDS = re.compile(r"\b(PROBLEM TO BE SOLVED|SOLUTION|SELECTED DRAWING|COPYRIGHT)\s*:", re.I)


def _fallback_text(text: str) -> str:
    return spaces(normalize_unicode(RE_SIMPLE_TAG.sub(" ", text)))


def _useful_length(text: str) -> int:
    """length without markup or LaTeX syntax (>tex< markers, $, \\commands, braces)"""
    text = re.sub(r">/?tex<|\$|\\[A-Za-z]+|[{}]", "", RE_SIMPLE_TAG.sub("", text))
    return len(re.sub(r"\s+", "", text))


def _damaged_patent(text: str) -> str:
    text = RE_DAMAGED_PATENT.sub("", text)
    text = RE_NS_SUB.sub(lambda m: f"<{m.group(1).lower()}>{m.group(2)}</{m.group(1).lower()}> ", text)
    return text.replace("?", " ")


def clean(text, profile: str = "title", language: str = None, key: str = None):
    """cleans a text according to its profile; non-text values are returned unchanged"""
    if not isinstance(text, str):
        return text
    if profile not in PROFILES:
        raise ValueError(f"unknown profile: {profile}")
    if profile == "identifier":
        return text.strip()
    text = correct(text, key)
    decoded = repair_mojibake(decode_entities(text))
    t = decoded
    if profile == "patent_title" and re.search(r"<SU[BP]\d/>|<NS\d+:", t):
        t = _damaged_patent(t)
    abstract = profile == "abstract"
    t = remove_tags(t, separator="\n" if abstract else " ")
    if profile != "name":
        t = convert_latex(t)
    t = normalize_unicode(t)
    if profile == "name":
        return spaces(t)
    if abstract:
        t = RE_BULLET.sub("\n• ", t)
        t = RE_JP_KEYWORDS.sub(lambda m: "\n" + m.group(1).upper() + ":", t)
    if language and not abstract:
        t = restore_case(t, language)
    t = split_glued_words(t, language or "en")
    t = formulas_to_subscripts(t)
    t = dashes(t)
    t = spaces(t, keep_newlines=abstract)
    # safeguard: loss of digits or truncation
    reference = _fallback_text(decoded)
    if (sum(c.isdigit() for c in t) < sum(c.isdigit() for c in reference) - 2
            or len(re.sub(r"\s+", "", t)) < 0.6 * _useful_length(reference)):
        logger.warning("cleaning abandoned (content lost): %r -> %r", text[:200], t[:200])
        return reference
    return t
