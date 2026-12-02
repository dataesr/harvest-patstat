"""
Markup (HTML, JATS, MathML, patent office XML) -> Unicode text without tags.

- italic, bold, underline, small caps: tag removed, text kept;
- subscripts / superscripts (<sub>, <inf>, <sb>, <sup>, <sp>, MathML msub/msup): Unicode characters (₂, ²) when
  they exist, flat text otherwise;
- paragraphs, line breaks, list items: separator (line break for abstracts, space otherwise);
- formulas (<tex-math>, <inline-formula>, <tex>, <formula>): LaTeX converted;
- processing instructions (<?Pub _newline ?>), comments, images: replaced by a space;
- a "< ... >" that is not a known tag stays text ("<eq.metformin or troglizazone>", "a<b").
"""
import re
import xml.etree.ElementTree as ET

from scientific_text_cleaner.scripts_sub_sup import to_superscript, to_subscript
from scientific_text_cleaner.latex import convert_latex, fragment_to_text

REMOVED = {"i", "italic", "em", "b", "bold", "strong", "u", "underline", "sc", "smallcaps", "roman", "span", "font",
            "small", "big", "a", "it", "bf", "o", "ovl", "overline", "named-content", "styled-content", "abbr",
            "jats:italic", "jats:bold", "jats:sub", "jats:sup", "scp", "sans-serif", "serif", "monospace", "tt", "var", "chem", "chemistry"}
SUBSCRIPT = {"sub", "inf", "sb"}
SUPERSCRIPT = {"sup", "sp"}
SEPARATORS = {"p", "br", "paragraph", "li", "ul", "ol", "div", "title", "heading", "list", "list-item", "abstract",
               "sec", "label", "caption", "table", "tr", "td", "newline"}
FORMULAS = {"tex", "tex-math", "inline-formula", "disp-formula", "formula", "texmath"}
DELETED = {"img", "graphic", "inline-graphic", "figure", "fig", "xref", "object-id"}
KNOWN = REMOVED | SUBSCRIPT | SUPERSCRIPT | SEPARATORS | FORMULAS | DELETED

RE_PI_COMMENT = re.compile(r"<\?.*?\?>|<!--.*?-->|<!\[CDATA\[|\]\]>", re.S)
RE_MATHML = re.compile(r"<(?:mml:)?math\b.*?</(?:mml:)?math>", re.S | re.I)
RE_TAG = re.compile(r"<(/?)([A-Za-z][\w.\-]*(?::[\w.\-]+)?)((?:\s+[^<>]*?)?)\s*(/?)>")
# empty tags of INPI titles: <SUP2/>, <SUB2/>, <SMALLCAPS/>
RE_EMPTY_PATENT = re.compile(r"<(?:SUP|SUB|SMALLCAPS)\d*\s*/>", re.I)


def _tag_name(name: str) -> str:
    name = name.lower()
    return name.split(":", 1)[1] if ":" in name and not name.startswith("jats:") else name


# --- MathML

def _mathml_text(el) -> str:
    tag = el.tag.split("}")[-1].split(":")[-1].lower()
    children = list(el)
    rendered = [_mathml_text(e) for e in children]
    if tag in ("mi", "mn", "mo", "mtext", "ms"):
        return (el.text or "").strip()
    if tag == "msub" and len(rendered) == 2:
        return rendered[0] + to_subscript(rendered[1])
    if tag == "msup" and len(rendered) == 2:
        return rendered[0] + to_superscript(rendered[1])
    if tag == "msubsup" and len(rendered) == 3:
        return rendered[0] + to_subscript(rendered[1]) + to_superscript(rendered[2])
    if tag == "mfrac" and len(rendered) == 2:
        return f"{rendered[0]}/{rendered[1]}"
    if tag == "msqrt":
        return "√(" + "".join(rendered) + ")"
    if tag in ("annotation", "annotation-xml"):
        return ""
    return (el.text or "").strip() + "".join(rendered)


def mathml_to_text(fragment: str) -> str:
    stripped = re.sub(r"\s+xmlns(:\w+)?=\"[^\"]*\"", "", fragment)
    stripped = re.sub(r"<(/?)mml:", r"<\1", stripped)
    try:
        return _mathml_text(ET.fromstring(stripped))
    except ET.ParseError:
        return re.sub(r"<[^>]+>", "", fragment)


# --- tags

# italics glued to neighbouring words ("in<i>Fragaria</i>x<i>ananassa</i>Duch.", "pv.<i>campestris</i>",
# "<i>IDH1</i>and"): space if the italic content (at least 2 characters) and the neighbouring word touch;
# "3-<i>O</i>-", "<i>N</i>,<i>N</i>" and mixed-case genes ("<i>lox</i>P-mutated") stay glued
ITALICS = r"(?:i|em|italic|it|jats:italic)"
RE_ITALIC_OPEN = re.compile(r"(?:(?<=[^\W\d_])|(?<=[a-z]{2}\.))(<" + ITALICS + r"(?:\s[^<>]*)?>)"
                                  r"(?=[^\W\d_][^\W_])")
RE_ITALIC_CLOSE = re.compile(r"(?<=[^\W_]{2})(</" + ITALICS + r">)(?=[^\W\d_])(?![A-Z](?![^\W\d_]))")


def remove_tags(text: str, separator: str = " ") -> str:
    """known tags interpreted, the rest of the text kept as is"""
    text = RE_EMPTY_PATENT.sub("", text)
    text = RE_ITALIC_CLOSE.sub(r"\1 ", RE_ITALIC_OPEN.sub(r" \1", text))
    text = RE_PI_COMMENT.sub(" ", text)
    if "math" in text:
        def replace_mathml(m):
            rendered = mathml_to_text(m.group(0))
            block = re.match(r"<(?:mml:)?math\b[^>]*display=\"block\"", m.group(0))
            glued = text[m.start() - 1:m.start()].isalpha() and rendered[:1].isalnum()
            return (" " if block or glued else "") + rendered + (" " if block else "")
        text = RE_MATHML.sub(replace_mathml, text)
    if "<" not in text:
        return text
    output = []          # text pieces
    stack = []           # (mode, start index in output)
    pos = 0
    for m in RE_TAG.finditer(text):
        name = _tag_name(m.group(2))
        if name not in KNOWN:
            continue
        output.append(text[pos:m.start()])
        pos = m.end()
        closing, self_closing = m.group(1) == "/", m.group(4) == "/"
        if name in SEPARATORS:
            output.append(separator)
        elif name in DELETED:
            output.append(" ")
        elif name in SUBSCRIPT | SUPERSCRIPT | FORMULAS:
            mode = "subscript" if name in SUBSCRIPT else "superscript" if name in SUPERSCRIPT else "formula"
            if self_closing:
                continue
            if not closing:
                stack.append((mode, len(output)))
            else:
                # last opening of the same mode
                for k in range(len(stack) - 1, -1, -1):
                    if stack[k][0] == mode:
                        _, start = stack.pop(k)
                        content = "".join(output[start:])
                        del output[start:]
                        if mode == "subscript":
                            output.append(to_subscript(content))
                        elif mode == "superscript":
                            output.append(to_superscript(content))
                        else:
                            formula = convert_latex(content) if "$" in content else fragment_to_text(content)
                            # space only if the formula is glued to a word ("Time<tex>ΣΔ</tex>Modulators")
                            before = "".join(output)[-1:]
                            after = text[pos:pos + 1]
                            output.append((" " if before.isalnum() else "") + formula
                                          + (" " if after.isalnum() else ""))
                        break
    output.append(text[pos:])
    return "".join(output)
