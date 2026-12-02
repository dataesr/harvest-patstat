"""
Chemical formulas written flat ("CO2", "H2SO4", "Li7La3Zr2O12") -> Unicode subscripts ("CO₂", "H₂SO₄").

Caution: many codes look like formulas (PC12, NS1, PB1, PS4, F16...). A sequence of element symbols
is only converted if:
- it contains at least two element symbols and a digit;
- and a digit appears in the middle (H2O, C2H5OH), or a two-letter symbol (SiO2, CaCO3), or at least
  three symbols (KNO3), or it is in the list of common small formulas (CO2, NO2, CH4...).
"""
import re

from scientific_text_cleaner.scripts_sub_sup import to_subscript

ELEMENTS = set("""H He Li Be B C N O F Ne Na Mg Al Si P S Cl Ar K Ca Sc Ti V Cr Mn Fe Co Ni Cu Zn Ga Ge As Se Br Kr
Rb Sr Y Zr Nb Mo Tc Ru Rh Pd Ag Cd In Sn Sb Te I Xe Cs Ba La Ce Pr Nd Pm Sm Eu Gd Tb Dy Ho Er Tm Yb Lu Hf Ta W Re
Os Ir Pt Au Hg Tl Pb Bi Po At Rn Fr Ra Ac Th Pa U Np Pu Am Cm""".split())
COMMON_FORMULAS = {"CO2", "NO2", "SO2", "SO3", "CH4", "CF4", "NH3", "NH4", "PH3", "CS2", "CO3", "NO3", "PO4", "SO4", "CH2",
            "CH3", "N2O", "O2", "O3", "N2", "H2", "CL2", "SF6", "BF3", "BF4", "PF6", "CN2", "NO", "NOX", "SIO2",
            "TIO2", "ZNO", "UO2", "BN3", "CO32", "ClO4", "HF2"}
RE_CANDIDATE = re.compile(r"(?<![\w.\-/])((?:[A-Z][a-z]?\d*){2,})(?![\w/])")
RE_SYMBOL = re.compile(r"([A-Z][a-z]?)(\d*)")


def _is_formula(token: str) -> bool:
    pieces = RE_SYMBOL.findall(token)
    if "".join(s + n for s, n in pieces) != token or not any(n for _, n in pieces):
        return False
    if any(s not in ELEMENTS for s, _ in pieces) or len(pieces) < 2:
        return False
    if any(len(n) > 2 for _, n in pieces):
        return False
    digit_in_middle = any(n for _, n in pieces[:-1])
    two_letters = any(len(s) == 2 for s, _ in pieces)
    return digit_in_middle or two_letters or len(pieces) >= 3 or token in COMMON_FORMULAS or token.upper() in COMMON_FORMULAS


def formulas_to_subscripts(text: str) -> str:
    def conv(m):
        token = m.group(1)
        if not _is_formula(token):
            return token
        return "".join(s + (to_subscript(n) if n else "") for s, n in RE_SYMBOL.findall(token))
    return RE_CANDIDATE.sub(conv, text)
