from __future__ import annotations

import re
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True, slots=True)
class Token:
    kind: str
    value: str
    line: int
    column: int


class TokenizerError(ValueError):
    pass


OPERATORS = ("<=", ">=", "!=", "=", "<", ">")
SYMBOLS = {"{": "LBRACE", "}": "RBRACE"}

# One compiled scanner instead of a per-character loop. ``\s`` matches exactly the characters
# ``str.isspace`` accepts; a backslash inside a string escapes the next character. An inline math
# expression ``@[ 1 / 8 * 5 ]`` is one atom, spaces and all.
_SCANNER = re.compile(
    r"""
    (?P<space>\s+)
    |(?P<comment>\#[^\n]*)
    |(?P<symbol>[{}])
    |(?P<op><=|>=|!=|=|<|>)
    |"(?P<string>(?:[^"\\]|\\.)*)"
    |(?P<math>@\[[^\]\n]*\])
    |(?P<atom>[^\s{}#<>=!"]+)
    """,
    re.VERBOSE | re.DOTALL,
)
_ESCAPE = re.compile(r"\\(.)", re.DOTALL)


def tokenize(text: str, path: Path | None = None) -> list[Token]:
    return list(iter_tokens(text, path))


def iter_tokens(text: str, path: Path | None = None) -> Iterator[Token]:
    line = 1
    line_start = 0  # index of the first character of the current line
    pos = 0
    end = len(text)
    match_at = _SCANNER.match

    while pos < end:
        match = match_at(text, pos)
        if match is None:
            column = pos - line_start + 1
            source = f" in {path}" if path else ""
            if text[pos] == '"':
                raise TokenizerError(f"Unterminated string at {line}:{column}{source}")
            raise TokenizerError(f"Unexpected character {text[pos]!r} at {line}:{column}{source}")
        kind = match.lastgroup
        next_pos = match.end()
        if kind == "atom" or kind == "math":
            yield Token("ATOM", match.group(kind), line, pos - line_start + 1)
        elif kind == "symbol":
            yield Token(SYMBOLS[text[pos]], text[pos], line, pos - line_start + 1)
        elif kind == "op":
            yield Token("OP", match.group(kind), line, pos - line_start + 1)
        elif kind == "string":
            value = match.group(kind)
            yield Token(
                "ATOM",
                _ESCAPE.sub(r"\1", value) if "\\" in value else value,
                line,
                pos - line_start + 1,
            )
        if kind == "space" or kind == "string":
            newlines = text.count("\n", pos, next_pos)
            if newlines:
                line += newlines
                line_start = text.rfind("\n", pos, next_pos) + 1
        pos = next_pos

    yield Token("EOF", "", line, end - line_start + 1)
