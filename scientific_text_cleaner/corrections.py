"""
Document-specific corrections (data/corrections.tsv): they replace the hard-coded replace() calls of previous
versions (STMicroelectronics patent abstracts, sulfo-aluminate cements, INPI titles...).

Columns: key, source (exact text to replace, or excerpt), replacement.
- key: DOI for publications (with or without https://doi.org/, case-insensitive), docdb_family_id for
  patents; a row with a key only applies to the document with that key;
- without a key: to any text containing the source.
"""
import csv
import os
import re
from functools import lru_cache

DATA_DIR = os.path.join(os.path.dirname(__file__), "data")


def normalize_key(key) -> str:
    """'https://doi.org/10.1271/BBB.59.1157' -> '10.1271/bbb.59.1157'; 64083039 -> '64083039'"""
    if key is None or key != key:
        return None
    key = re.sub(r"^(?:https?://(?:dx\.)?doi\.org/|doi:)", "", str(key).strip(), flags=re.I).lower()
    return key or None


def corrected_keys() -> set:
    return set(_table()[1])


@lru_cache(maxsize=1)
def _table() -> tuple:
    path = os.path.join(DATA_DIR, "corrections.tsv")
    if not os.path.exists(path):
        return (), {}
    general, by_key = [], {}
    with open(path, encoding="utf-8") as f:
        for r in csv.DictReader((l for l in f if not l.startswith("#")), delimiter="\t"):
            source = r["source"].replace("\\n", "\n")
            replacement = r["replacement"].replace("\\n", "\n")
            if r.get("key"):
                by_key.setdefault(normalize_key(r["key"]), []).append((source, replacement))
            else:
                general.append((source, replacement))
    return tuple(general), by_key


def correct(text: str, key: str = None) -> str:
    general, by_key = _table()
    for source, replacement in list(general) + by_key.get(normalize_key(key), []):
        if source in text:
            text = text.replace(source, replacement)
    return text
