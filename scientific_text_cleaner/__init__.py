"""
scientific_text_cleaner: cleaning of titles, abstracts and metadata of publications and patents
for display (scanR) — Unicode text, without HTML tags.

    from scientific_text_cleaner import clean_text, clean
    clean("CO<sub>2</sub> capture - a 24.7% gain", "title")          -> "CO₂ capture – a 24.7% gain"
    clean("PROCEDE DE FABRICATION D'UN COMPOSANT", "title", language="fr")
                                                                     -> "Procédé de fabrication d'un composant"
    clean(abstract, "abstract")                                      -> paragraphs and lists on separate lines
    clean_text(value)                                                -> clean(value, "title") (v1 API)
"""
from scientific_text_cleaner.corrections import corrected_keys, normalize_key
from scientific_text_cleaner.profiles import PROFILES, clean


def clean_text(value, profile: str = "title", language: str = None):
    """compatibility with v1 (get_publi_from_oa); the result no longer has HTML tags"""
    return clean(value, profile, language)


def clean_column(series, profile: str = "title", language: str = None, keys=None):
    """
    cleans a pandas column, processing each distinct value only once;
    keys (series aligned with series: DOI or docdb_family_id): applies the document-specific corrections
    """
    values = series.dropna().unique()
    table = {v: clean(v, profile, language) for v in values}
    output = series.map(lambda v: table.get(v, v) if isinstance(v, str) else v)
    if keys is not None and profile != "identifier":
        to_correct = corrected_keys()
        normalized = keys.map(normalize_key)
        mask = normalized.isin(to_correct) & series.notna() if to_correct else None
        if mask is not None and mask.any():
            output.loc[mask] = [clean(v, profile, language, key=k)
                                for v, k in zip(series[mask], normalized[mask])]
    return output


__all__ = ["clean_text", "clean", "clean_column", "PROFILES"]
