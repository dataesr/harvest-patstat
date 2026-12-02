# scientific_text_cleaner

Cleaning of titles, abstracts and metadata of patents and publications for display on scanR.
The output is **Unicode text without HTML tags**: subscripts and superscripts as characters (CO₂, mm², ⁶⁻, ™).

```python
from scientific_text_cleaner import clean, clean_column

clean("PROCEDE UTILISANT DES MESURES DE PUISSANCES POUR DETERMINER DES DONNEES", "patent_title", "fr")
# 'Procédé utilisant des mesures de puissances pour déterminer des données'
clean("24.7% Record Efficiency HIT Solar Cell", "title")      # '24.7% Record Efficiency HIT Solar Cell'
clean("Le procédé comprend : • une étape (E1), • une étape (E2)", "abstract")
# 'Le procédé comprend :\n• une étape (E1),\n• une étape (E2)'
fam["title_fr"] = clean_column(fam["title_fr"], "patent_title", "fr")   # each distinct value once
```

## Profiles

| Profile | Fields | Steps |
|---|---|---|
| `title` | publication titles | entities, mojibake, markup, LaTeX, Unicode, formulas, dashes, spaces; case restoration if `language` is given |
| `patent_title` | patent titles (title_fr, title_en, title_default) | `title` + repair of damaged INPI titles (`<SUP2/>? <SUB2/>?2?…`, `CO <NS1:SUB>2</NS1:SUB>`) |
| `abstract` | abstracts | like `title`, with paragraphs and lists on separate lines (`<P>`, `•`, `PROBLEM TO BE SOLVED:`) |
| `name` | authors, journals, publishers, institutions | entities, mojibake, tags, Unicode, spaces |
| `identifier` | DOI, ISSN, language, type, volume, issue, codes | only leading and trailing spaces removed |

**Safeguard.** If the result loses digits or more than 40 % of the useful text, the simply decoded text is returned and a warning is logged. On fall2025 and spring2026, this never happens.

## Steps

| Module | Role |
|---|---|
| `entities.py` | HTML entities, including double-escaped ones (`&amp;lt;`, `$lt;`); mojibake (`â€œ` → `“`, `LeÃ£o` → `Leão`, `Ã une` → `à une`); isolated cp1252 characters (`\x9cuvre` → `œuvre`, `R\x92R\x92\x92` → `R′R″`); UTF-8 symbols that lost their lead byte (`\x89¤` → `≤`) |
| `markup.py` | HTML, JATS, MathML and patent XML → text. Italic, bold and small caps removed; `<sub>`, `<inf>`, `<sup>`, `msub`, `msup` → Unicode subscripts and superscripts; paragraphs → line break; `<?Pub _newline ?>` → space; a `<…>` that is not a known tag stays text (`<eq.metformin or troglizazone>`) |
| `latex.py` | LaTeX only inside `$…$`, `$$…$$`, `\(…\)`, `<tex-math>` or `<tex>`; `%` escaped (v1 truncated 74 titles) |
| `scripts_sub_sup.py` | tables of Unicode subscripts and superscripts; text left flat when a character does not exist |
| `chemistry.py` | `CO2` → `CO₂`, `Li7La3Zr2O12` → `Li₇La₃Zr₂O₁₂`, without touching `PC12`, `NS1`, `F16`, `A320`, `5G` |
| `typography.py` | NFC instead of NFKC (`mm²` kept); ligatures, special spaces; context-dependent dashes (see below) |
| `case.py` | case restoration of all-caps titles, with accents and acronyms (vocabulary `data/vocabulary_*.tsv.gz`); splitting of words glued together by the loss of an italic tag (`ofEscherichia` → `of Escherichia`) |
| `corrections.py` | document-specific corrections (`data/corrections.tsv`): DOI key for publications, `docdb_family_id` for patents; `clean_column(series, profile, language, keys=…)` applies them |

**Dashes.**
- Hyphen `-` in compound words and codes: `lithium-ion`, `COVID-19`, `5-HT7`, `IL-6`.
- En dash `–` in number ranges: `2–5 mm`, `1990–2000`.
- Spaced en dash ` – ` for parenthetical dashes.
- Minus sign `−` before a number: `−20 °C`.

**Case restoration.**
- The vocabulary is built by `scripts/build_vocabulary.py` from mixed-case texts: patent abstracts and titles, OpenAlex titles. Titles count ten times more than abstracts.
- On 2,000 French titles and 2,000 English titles in mixed case, put in capitals without accents and then case-restored (vocabulary built without them), 98.4 % (French) and 98.7 % (English) of the words get back their exact spelling.
- Most of the remaining differences come from the original titles: initial capitals in English, « boite » or « boîte ».
- Limit: words whose accented and unaccented forms are both common keep the more frequent one, for example « placés » for « PLACES ».

## Measurements (spring2026 and fall2025)

| Field | Distinct values | Modified | Duration |
|---|---|---|---|
| title_fr | 154,062 | 108,802 (mostly case) | 35 s |
| title_en | 189,732 | 138,804 | 40 s |
| abstract_fr | 167,122 | 44,366 | 162 s |
| abstract_en | 188,096 | 29,907 | 133 s |
| title (OpenAlex) | 78,016 | 8,146 | 9 s |

After cleaning:
- OpenAlex titles: 0 tags (3,503 before), 0 `$` (93 before), 0 entities (379 before);
- abstracts: 21 unknown tags stay text (`<filename>`, `<arrow>`, `<<pi>>`);
- a few `$` remain in patent abstracts, where they are used as notation (`C4A3$` in cement chemistry).

Details and a before/after sample are in `controle_nettoyage_textes.xlsx`.

## Missing spaces

A BERT model was tried and then discarded: it damaged 15 % of clean titles and split names written as one word (WarpMap). Words glued together by the loss of an italic tag (« ofJacobaea ») are handled by the vocabulary-based rule of `case.split_glued_words`, which fixes 216 OpenAlex titles.

## Tests

`pytest tests/scientific_text_cleaner`: each defect found on fall2025 and spring2026 has its test.
