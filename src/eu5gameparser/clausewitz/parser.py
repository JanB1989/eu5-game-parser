from __future__ import annotations

import os
import time
from collections.abc import Iterator
from pathlib import Path

from eu5gameparser.clausewitz.syntax import CDocument, CEntry, CList, Scalar, SourceLocation, Value
from eu5gameparser.clausewitz.tokenizer import Token, iter_tokens


class ParserError(ValueError):
    pass


_EMPTY_LOCATION = SourceLocation(None, 0, 0)
# Event files define file-local triggers and effects as ``scripted_trigger <name> = { ... }``; the entry key
# keeps both words.
_LOCAL_DEFINITION_KEYWORDS = frozenset({"scripted_trigger", "scripted_effect"})


class _Parser:
    def __init__(
        self,
        tokens: Iterator[Token],
        path: Path | None,
        *,
        source_locations: bool = True,
    ) -> None:
        self.tokens = tokens
        self.path = path
        self.token = next(self.tokens)
        self.source_locations = source_locations

    def parse_document(self) -> CDocument:
        entries: list[CEntry] = []
        while not self._at("EOF"):
            entries.append(self._parse_entry())
        return CDocument(entries=entries, path=self.path)

    def _parse_entry(self) -> CEntry:
        key = self._expect("ATOM")
        key_value = key.value
        if key_value in _LOCAL_DEFINITION_KEYWORDS and self._at("ATOM"):
            key_value = f"{key_value} {self._expect('ATOM').value}"
        op = self._expect("OP")
        value = self._parse_value()
        return CEntry(
            key=key_value,
            op=op.value,
            value=value,
            location=self._location(key),
        )

    def _parse_value(self) -> Value:
        if self._at("LBRACE"):
            return self._parse_list()
        atom = self._expect("ATOM")
        return parse_scalar(atom.value)

    def _parse_list(self) -> CList:
        self._expect("LBRACE")
        entries: list[CEntry] = []
        items: list[Value] = []
        while not self._at("RBRACE"):
            if self._at("EOF"):
                raise self._error("Unexpected end of file inside block")
            if self._at("LBRACE"):
                items.append(self._parse_list())
                continue
            atom = self._expect("ATOM")
            if self._at("OP"):
                op = self._expect("OP")
                entries.append(
                    CEntry(
                        key=atom.value,
                        op=op.value,
                        value=self._parse_value(),
                        location=self._location(atom),
                    )
                )
            else:
                items.append(parse_scalar(atom.value))
        self._expect("RBRACE")
        return CList(entries=entries, items=items)

    def _at(self, kind: str) -> bool:
        return self.token.kind == kind

    def _expect(self, kind: str) -> Token:
        token = self.token
        if token.kind != kind:
            raise self._error(f"Expected {kind}, got {token.kind}")
        self.token = next(self.tokens)
        return token

    def _error(self, message: str) -> ParserError:
        token = self.token
        source = f" in {self.path}" if self.path else ""
        return ParserError(f"{message} at {token.line}:{token.column}{source}")

    def _location(self, token: Token) -> SourceLocation:
        if not self.source_locations:
            return _EMPTY_LOCATION
        return SourceLocation(self.path, token.line, token.column)


def parse_scalar(value: str) -> Scalar:
    lowered = value.lower()
    if lowered == "yes":
        return True
    if lowered == "no":
        return False
    try:
        if any(marker in value for marker in (".", "e", "E")):
            return float(value)
        return int(value)
    except ValueError:
        return value


def parse_text(text: str, path: str | Path | None = None) -> CDocument:
    """Parse ``text``. Results are memoised per (text, path): the same file is parsed many times per
    build or test session, and parsed documents are never modified in place."""
    parsed_path = Path(path) if path is not None else None
    key = (text, str(parsed_path) if parsed_path is not None else None)
    document = _TEXT_CACHE.get(key)
    if document is None:
        document = _Parser(iter_tokens(text, parsed_path), parsed_path).parse_document()
        _remember(key, document, len(text))
    return document


def parse_value_text(
    text: str,
    path: str | Path | None = None,
    *,
    source_locations: bool = True,
) -> Value:
    parsed_path = Path(path) if path is not None else None
    parser = _Parser(
        iter_tokens(text, parsed_path),
        parsed_path,
        source_locations=source_locations,
    )
    value = parser._parse_value()
    if not parser._at("EOF"):
        raise parser._error("Expected EOF after value")
    return value


def parse_file(path: str | Path, encoding: str = "utf-8-sig") -> CDocument:
    """Parse a file. A file whose stat is unchanged since it was cached, and whose modification time was
    already older than ``_RACY_NS`` when it was cached, is not re-read (the game install sits on a slow
    Windows mount under WSL). Anything else is re-read and resolved through the content cache."""
    parsed_path = Path(path)
    stat = os.stat(parsed_path)
    signature = (stat.st_mtime_ns, stat.st_size, stat.st_ino)
    key = (str(parsed_path), encoding)
    cached = _FILE_CACHE.get(key)
    if cached is not None and cached[0] == signature:
        return cached[1]
    document = parse_text(parsed_path.read_text(encoding=encoding), parsed_path)
    if stat.st_mtime_ns < time.time_ns() - _RACY_NS:
        _FILE_CACHE[key] = (signature, document)
    else:
        _FILE_CACHE.pop(key, None)
    return document


def clear_parse_cache() -> None:
    _TEXT_CACHE.clear()
    _FILE_CACHE.clear()
    _CACHE_SIZE[0] = 0


_RACY_NS = 2_000_000_000
_CACHE_LIMIT_CHARS = 1_000_000_000
_TEXT_CACHE: dict[tuple[str, str | None], CDocument] = {}
_FILE_CACHE: dict[tuple[str, str], tuple[tuple[int, int, int], CDocument]] = {}
_CACHE_SIZE = [0]


def _remember(key: tuple[str, str | None], document: CDocument, size: int) -> None:
    if _CACHE_SIZE[0] + size > _CACHE_LIMIT_CHARS:
        clear_parse_cache()
    _TEXT_CACHE[key] = document
    _CACHE_SIZE[0] += size
