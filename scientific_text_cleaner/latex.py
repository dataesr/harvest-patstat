"""
LaTeX: conversion of delimited fragments only ($...$, \\(...\\), <tex-math>, <tex>) into Unicode text.

The whole text is never passed to pylatexenc: a '%' starts a comment there and used to delete the end of titles
("24.7% Record Efficiency..." -> "24.7").
"""
import re

from pylatexenc.latex2text import LatexNodes2Text

from scientific_text_cleaner.scripts_sub_sup import SUPERSCRIPTS, SUBSCRIPTS, REVERSE, to_superscript, to_subscript

SUB_SUPERSCRIPTS = re.escape("".join(set(SUBSCRIPTS.values()) | set(SUPERSCRIPTS.values())))


def _flatten(text: str) -> str:
    return "".join(REVERSE.get(c, c) for c in text)


_CONVERTER = LatexNodes2Text(math_mode="text", strict_latex_spaces=True)

# formatting commands without useful content
RE_FORMATTING = re.compile(r"\\(?:rm|mathrm|text|textrm|hbox|mbox|mathbf|bf|mathit|it|boldsymbol|operatorname)\b\s*")
RE_SUPERSCRIPT = re.compile(r"\^\s*(\{([^{}]*)\}|\\?[A-Za-z0-9+\-−∘])")
RE_SUBSCRIPT = re.compile(r"_\s*(\{([^{}]*)\}|\\?[A-Za-z0-9+\-−])")
# $...$: no $ nor line break inside, at most 200 characters
RE_DOLLARS = re.compile(r"(?<!\\)\$\s?([^$\n]{1,200}?)\s?(?<!\\)\$")
RE_TEX_BACKSLASH = re.compile(r">/?tex<")
RE_DOUBLE_DOLLARS = re.compile(r"\$\$(.{1,200}?)\$\$")
RE_PARENTHESES = re.compile(r"\\\((.{1,200}?)\\\)")
# fragments without backslash but with glued command names (IEEE sources: "$SigmaDelta$")
GREEK_NAMES = ["Sigma", "Delta", "alpha", "beta", "gamma", "delta", "mu", "pi", "Omega", "omega", "lambda", "sigma",
              "theta", "tau", "phi", "epsilon", "eta", "kappa", "rho", "chi", "psi", "Gamma", "Lambda", "Phi", "Psi",
              "Theta", "nu", "xi", "zeta"]
RE_BARE_GREEK = re.compile(r"(?<![\\A-Za-z])(" + "|".join(sorted(GREEK_NAMES, key=len, reverse=True))
                           + r")(?=[A-Z]|\b)")


def _sub_superscripts(expr: str) -> str:
    expr = RE_SUPERSCRIPT.sub(lambda m: "\x01" + (m.group(2) if m.group(2) is not None else m.group(1)) + "\x02", expr)
    expr = RE_SUBSCRIPT.sub(lambda m: "\x03" + (m.group(2) if m.group(2) is not None else m.group(1)) + "\x04", expr)
    return expr


def fragment_to_text(expr: str) -> str:
    """'\\Sigma\\Delta' -> 'ΣΔ', 'x^{2}' -> 'x²', 'f_{max}' -> 'fₘₐₓ', '128\\,\\times' -> '128 ×'"""
    if not expr or not expr.strip():
        return expr
    if "\\" not in expr:
        for _ in range(2):  # "SigmaDelta": the second name is only recognized after the first one
            expr = RE_BARE_GREEK.sub(r"\\\1 ", expr)
    expr = RE_FORMATTING.sub("", expr)
    expr = _sub_superscripts(expr)
    expr = expr.replace("%", r"\%")
    try:
        text = _CONVERTER.latex_to_text(expr)
    except Exception:  # malformed fragment: keep the raw text, without the braces
        text = expr.replace("{", "").replace("}", "")
    text = re.sub("\x01(.*?)\x02", lambda m: to_superscript(m.group(1)), text)
    text = re.sub("\x03(.*?)\x04", lambda m: to_subscript(m.group(1)), text)
    return re.sub(r"\s+", " ", text.replace("\x01", "").replace("\x02", "").replace("\x03", "")
                  .replace("\x04", "")).strip()


def convert_latex(text: str) -> str:
    """replaces the $...$ and \\(...\\) fragments with their text"""
    if "tex<" in text:  # reversed IEEE markers: "Time>tex<$SigmaDelta$>/tex<Modulator"
        text = RE_TEX_BACKSLASH.sub(" ", text)
    if "$" in text:
        text = RE_DOUBLE_DOLLARS.sub(lambda m: "$" + m.group(1) + "$", text)
        text = RE_DOLLARS.sub(lambda m: "\x05" + fragment_to_text(m.group(1)) + "\x06", text)
        # fragment reduced to a subscript or superscript: glued to the previous word ("TiO $_{2-x}$" -> "TiO₂₋ₓ");
        # digit repeated in plain text after the subscript by some sources ("CO $_2$ 2" -> "CO₂")
        text = re.sub(r"\s*\x05([" + SUB_SUPERSCRIPTS + r"]+)\x06(?:\s+(\d+)\b)?",
                      lambda m: m.group(1) if m.group(2) and _flatten(m.group(1)) == m.group(2)
                      else m.group(1) + (" " + m.group(2) if m.group(2) else ""), text)
        text = text.replace("\x05", "").replace("\x06", "")
    if "\\(" in text:
        text = RE_PARENTHESES.sub(lambda m: fragment_to_text(m.group(1)), text)
    return text
