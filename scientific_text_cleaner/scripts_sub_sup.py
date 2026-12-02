"""Subscripts and superscripts as Unicode characters (display without HTML tags)."""

SUBSCRIPTS = dict(zip("0123456789+-−=()aeoxhklmnpstijruvβγρφχə",
                   "₀₁₂₃₄₅₆₇₈₉₊₋₋₌₍₎ₐₑₒₓₕₖₗₘₙₚₛₜᵢⱼᵣᵤᵥᵦᵧᵨᵩᵪₔ"))
SUPERSCRIPTS = dict(zip("0123456789+-−=()abcdefghijklmnoprstuvwxyzABDEGHIJKLMNOPRTUVWβγδθφχ",
                     "⁰¹²³⁴⁵⁶⁷⁸⁹⁺⁻⁻⁼⁽⁾ᵃᵇᶜᵈᵉᶠᵍʰⁱʲᵏˡᵐⁿᵒᵖʳˢᵗᵘᵛʷˣʸᶻᴬᴮᴰᴱᴳᴴᴵᴶᴷᴸᴹᴺᴼᴾᴿᵀᵁⱽᵂᵝᵞᵟᶿᵠᵡ"))
# common superscripts without a character-by-character equivalent
SUPERSCRIPT_WORDS = {"TM": "™", "SM": "℠", "®": "®", "o": "°", "∘": "°", "circ": "°", "°": "°"}
REVERSE = {**{v: k for k, v in SUBSCRIPTS.items()}, **{v: k for k, v in SUPERSCRIPTS.items()}}


def _convert(text: str, table: dict):
    """converted text if every character (except spaces) has an equivalent, None otherwise"""
    text = text.strip()
    if not text:
        return ""
    if all(c in table for c in text.replace(" ", "")):
        return "".join(table.get(c, "") for c in text.replace(" ", ""))
    return None


def to_subscript(text: str) -> str:
    """'2' -> '₂', 'max' -> 'ₘₐₓ'; otherwise the text unchanged (flat display, without loss)"""
    res = _convert(text, SUBSCRIPTS)
    return res if res is not None else text


def to_superscript(text: str) -> str:
    """'2' -> '²', '6−' -> '⁶⁻', 'TM' -> '™'; otherwise the text unchanged"""
    t = text.strip()
    if t in SUPERSCRIPT_WORDS:
        return SUPERSCRIPT_WORDS[t]
    res = _convert(t, SUPERSCRIPTS)
    return res if res is not None else t


def is_convertible(text: str, subscript: bool) -> bool:
    t = text.strip()
    if not subscript and t in SUPERSCRIPT_WORDS:
        return True
    return _convert(t, SUBSCRIPTS if subscript else SUPERSCRIPTS) is not None
