"""
Typography: Unicode compatibility characters, context-dependent dashes, spaces.

Dashes:
- hyphen (compound words, prefixes, codes: "lithium-ion", "COVID-19", "5-HT7", "β-glucan"): "-";
- range between two numbers ("2-5 GHz", "1990-2000", "pages 12-15"): en dash without spaces "–";
- parenthetical dash or separation between two words (" - ", " -- ", " — "): en dash between spaces " – ";
- minus sign before a number ("-20 °C", "(-5)", "=-3"): "−" (U+2212).
"""
import re
import unicodedata

# targeted compatibility: ligatures, full width, special spaces; ² ₂ ½ ™ are NOT reduced to their base
COMPAT = {"ﬀ": "ff", "ﬁ": "fi", "ﬂ": "fl", "ﬃ": "ffi", "ﬄ": "ffl", "ﬅ": "st", "ﬆ": "st",
          " ": " ", " ": " ", " ": " ", " ": " ", " ": " ", " ": " ", " ": " ",
          " ": " ", " ": " ", " ": " ", " ": " ", " ": " ", "　": " ",
          "​": "", "‌": "", "‍": "", "⁠": "", "﻿": "", "­": "",
          "‐": "-", "‑": "-", "‒": "–", "―": "—", "−": "−", "﹘": "—", "﹣": "-",
          "－": "-", "´": "'", "′": "′", "`": "'"}
COMPAT.update({chr(c): chr(c - 0xFEE0) for c in range(0xFF01, 0xFF5F)})  # full width -> ASCII
COMPAT_TABLE = str.maketrans(COMPAT)
RE_CONTROL = re.compile(r"[\x00-\x08\x0b-\x1f\x7f-\x9f]")
DASHES = "-–—"


def normalize_unicode(text: str) -> str:
    """NFC (not NFKC, which flattened mm² into mm2) + targeted compatibility table"""
    return RE_CONTROL.sub("", unicodedata.normalize("NFC", text).translate(COMPAT_TABLE))


def dashes(text: str) -> str:
    # parenthetical dash: dash (or double dash) surrounded by spaces between two words
    text = re.sub(r"(?<=\S)\s+(?:--|[" + DASHES + r"])\s+(?=\S)", " – ", text)
    # number range: "2-5", "1990 - 2000", "12–15" (not after a letter or a dot: "COVID-19",
    # "5-HT", "v1.2-3" stay hyphens)
    text = re.sub(r"(?<![\w.,/])(\d+(?:[.,]\d+)?)\s?[-–—]\s?(\d+(?:[.,]\d+)?)(?![\w-]*[A-Za-z])(?!-)",
                  lambda m: f"{m.group(1)}–{m.group(2)}", text)
    # minus sign: at the start, after a space, a parenthesis or an operator, before a number
    text = re.sub(r"(^|[\s(\[=<>≤≥±])[-–](?=\d)", r"\1−", text)
    return text


def spaces(text: str, keep_newlines: bool = False) -> str:
    if keep_newlines:
        lines = [re.sub(r"[ \t]+", " ", l).strip() for l in text.split("\n")]
        return "\n".join(l for l in lines if l)
    return re.sub(r"\s+", " ", text).strip()
