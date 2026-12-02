"""HTML entities (including double-escaped ones) and mojibake repair (UTF-8 read as cp1252/latin-1)."""
import html
import re

RE_MOJIBAKE = re.compile("Ã[\u0080-¿]|Ã[ -~]|â€|Â[\u0080-¿°µ±²³·]|Î[\u0080-¿]")
# entities written without a semicolon or with a $ instead of the & ("$lt;inf$gt;")
RE_DOLLAR_ENTITY = re.compile(r"\$(lt|gt|amp);")


def decode_entities(text: str) -> str:
    """'&amp;lt;sub&amp;gt;' -> '<sub>' (decoding repeated until stable)"""
    text = RE_DOLLAR_ENTITY.sub(r"&\1;", text)
    previous = None
    while previous != text:
        previous, text = text, html.unescape(text)
    return text


def _byte(c: str) -> bytes:
    try:
        return c.encode("cp1252")
    except UnicodeEncodeError:
        return c.encode("latin-1") if ord(c) < 256 else c.encode("utf-8")


def _repair_segment(seg: str) -> str:
    """each character becomes the byte it represented again (cp1252, otherwise latin-1), then UTF-8 decoding"""
    try:
        return b"".join(_byte(c) for c in seg).decode("utf-8")
    except UnicodeDecodeError:
        return seg


# fragments that lost a byte (non-breaking space, control character): cannot be repaired by decoding
FRAGMENTS = [(re.compile(r"Ã(?=\s)"), "à"), (re.compile(r"Å\x93?(?=uvre)"), "œ"), (re.compile(r"â\x80?¢"), "•"),
             (re.compile(r"â\x80?\x93"), "–"), (re.compile(r"â\x80?\x99"), "’")]


# cp1252 characters left as C1 controls (\x80-\x9f): '\x93arilo\x94' -> '“arilo”', 'NR\x92R\x92\x92' -> 'NR′R″'
RE_C1 = re.compile("[\x80-\x9f]")
# UTF-8 symbol sequences (E2 xx xx) whose lead byte was lost: '\x80¢' -> '•', '\x89¤' -> '≤'
RE_WITHOUT_E2 = re.compile("[\x80-\x9f][\x80-\xbf]")
E2_BLOCKS = [(0x2000, 0x206F), (0x2100, 0x214F), (0x2190, 0x22FF), (0x25A0, 0x25FF)]
PRIMES = [(re.compile("(?<=[A-Z])\x92\x92"), "″"), (re.compile("(?<=[A-Z])\x92(?![a-z])"), "′")]


def decode_c1(text: str) -> str:
    """isolated C1 controls read as cp1252; bytes undefined in cp1252 are left (removed later)"""
    if not RE_C1.search(text):
        return text
    for pattern, replacement in PRIMES:
        text = pattern.sub(replacement, text)

    def symbol(m):
        try:
            c = (b"\xe2" + m.group(0).encode("latin-1")).decode("utf-8")
        except UnicodeDecodeError:
            return m.group(0)
        return c if any(a <= ord(c) <= b for a, b in E2_BLOCKS) else m.group(0)
    text = RE_WITHOUT_E2.sub(symbol, text)

    def char(m):
        try:
            return m.group(0).encode("latin-1").decode("cp1252")
        except UnicodeDecodeError:
            return m.group(0)
    return RE_C1.sub(char, text)


def repair_mojibake(text: str) -> str:
    """'â€œsafety switchâ€\x9d' -> '“safety switch”', 'LeÃ£o' -> 'Leão', '\x93arilo\x94' -> '“arilo”'"""
    return decode_c1(_repair_mojibake(text))


def _repair_mojibake(text: str) -> str:
    if not RE_MOJIBAKE.search(text):
        return text
    whole = _repair_segment(text)
    if whole != text and not RE_MOJIBAKE.search(whole):
        return whole
    # word-by-word repair (text mixing correct characters and mojibake), then isolated fragments
    for pattern, replacement in FRAGMENTS:
        text = pattern.sub(replacement, text)
    return re.sub(r"\S+", lambda m: _repair_segment(m.group(0)) if RE_MOJIBAKE.search(m.group(0)) else m.group(0),
                  text)
