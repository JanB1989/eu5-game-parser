from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any

from eu5gameparser import _native


CountryMetadataValue = str | float | int | bool | None


@dataclass(frozen=True)
class SaveReferenceMaps:
    population_sizes: dict[int, float] = field(default_factory=dict)
    population: dict[int, dict[str, str | float | None]] = field(default_factory=dict)
    countries: dict[int, dict[str, CountryMetadataValue]] = field(default_factory=dict)
    provinces: dict[int, str | None] = field(default_factory=dict)


REFERENCE_TARGET_SECTIONS = frozenset({"population", "countries", "provinces", "diplomacy_manager"})
_DATABASE_RE = re.compile(r"\bdatabase\s*=\s*\{")
_ID_BLOCK_RE = re.compile(r"(?m)(?:^|\s)(\d+)\s*=\s*\{")
_DEPENDENCY_RE = re.compile(r"(?m)(?:^|\s)dependency\s*=\s*\{")
_SIZE_RE = re.compile(r"(?m)(?:^|\s)size\s*=\s*([-+]?\d+(?:\.\d+)?)")
_SCALAR_RE = re.compile(r'(?m)(?:^|\s){key}\s*=\s*("[^"]*"|[^\s{{}}#=]+)')
_SUBJECT_TYPE_RE = re.compile(
    r'flag\s*=\s*"subject_type".*?\bobject\s*=\s*("[^"]*"|[^\s{}#=]+)',
    re.DOTALL,
)


def extract_reference_maps(raw_sections: dict[str, str]) -> SaveReferenceMaps:
    population = _population_from_raw(raw_sections.get("population"))
    countries = _countries_from_raw(raw_sections.get("countries"))
    merge_country_subject_relationships(
        countries,
        _subject_relationships_from_raw(raw_sections.get("diplomacy_manager")),
    )
    return SaveReferenceMaps(
        population_sizes={
            item_id: data["size"]
            for item_id, data in population.items()
            if isinstance(data.get("size"), float)
        },
        population=population,
        countries=countries,
        provinces=_provinces_from_raw(raw_sections.get("provinces")),
    )


def reference_maps_from_root(
    *,
    population_sizes: dict[int, float],
    population: dict[int, dict[str, str | float | None]] | None = None,
    countries: dict[int, dict[str, CountryMetadataValue]],
    provinces: dict[int, str | None],
) -> SaveReferenceMaps:
    return SaveReferenceMaps(
        population_sizes=population_sizes,
        population=population or {},
        countries=countries,
        provinces=provinces,
    )


def _population_sizes_from_raw(section: str | None) -> dict[int, float]:
    return {
        item_id: data["size"]
        for item_id, data in _population_from_raw(section).items()
        if isinstance(data.get("size"), float)
    }


def _population_from_raw(section: str | None) -> dict[int, dict[str, str | float | None]]:
    rows: dict[int, dict[str, str | float | None]] = {}
    database = _database_body(section)
    if database is None:
        return rows
    for item_id, block in _iter_id_blocks(database):
        size = _scalar_float(_first_scalar(block, "size"))
        pop_type = _first_scalar(block, "type")
        rows[item_id] = {"type": pop_type, "size": size}
    return rows


def merge_country_subject_relationships(
    countries: dict[int, dict[str, CountryMetadataValue]],
    relationships: dict[int, dict[str, int | str | None]],
) -> None:
    for subject_id, relationship in relationships.items():
        subject = countries.get(subject_id)
        if subject is None:
            continue
        overlord_id = relationship.get("overlord_country_id")
        subject_type = str(relationship.get("subject_type") or "")
        overlord = countries.get(overlord_id) if isinstance(overlord_id, int) else None
        subject["overlord_country_id"] = overlord_id
        subject["overlord_tag"] = (overlord or {}).get("tag")
        subject["overlord_name"] = (overlord or {}).get("name") or (overlord or {}).get("tag")
        subject["subject_type"] = subject_type
        subject["is_subject"] = True
        subject["is_colony"] = subject_type == "colonial_nation"


def _countries_from_raw(section: str | None) -> dict[int, dict[str, CountryMetadataValue]]:
    rows: dict[int, dict[str, CountryMetadataValue]] = {}
    database = _database_body(section)
    if database is None:
        return rows
    for item_id, block in _iter_id_blocks(database):
        tag = (
            _first_scalar(block, "definition")
            or _first_scalar(block, "tag")
            or _first_scalar(block, "country_name")
            or _first_scalar(block, "name")
        )
        name = _first_scalar(block, "country_name") or _first_scalar(block, "name") or tag
        currency = _first_block(block, "currency_data")
        economy = _first_block(block, "economy")
        score = _first_block(block, "score")
        score_rating = _first_block(score, "score_rating") if score is not None else None
        rows[item_id] = {
            "tag": tag,
            "name": name,
            "country_type": _first_scalar(block, "country_type"),
            "rank": _first_scalar(block, "level"),
            "capital": _scalar_int(_first_scalar(block, "capital")),
            "primary_culture": _scalar_int(_first_scalar(block, "primary_culture")),
            "primary_religion": _scalar_int(
                _first_scalar(block, "primary_religion") or _first_scalar(block, "religion")
            ),
            "population": _scalar_float(_first_scalar(block, "population")),
            "gold": _scalar_float(_first_scalar(currency or "", "gold")),
            "stability": _scalar_float(_first_scalar(currency or "", "stability")),
            "prestige": _scalar_float(_first_scalar(currency or "", "prestige")),
            "government_power": _scalar_float(_first_scalar(currency or "", "government_power")),
            "purity": _scalar_float(_first_scalar(currency or "", "purity")),
            "righteousness": _scalar_float(_first_scalar(currency or "", "righteousness")),
            "expense": _scalar_float(_first_scalar(economy or "", "expense")),
            "loan_capacity": _scalar_float(_first_scalar(economy or "", "loan_capacity")),
            "coin_minting": _scalar_float(_first_scalar(economy or "", "coin_minting")),
            "score_ADM": _scalar_float(_first_scalar(score_rating or "", "ADM")),
            "score_MIL": _scalar_float(_first_scalar(score_rating or "", "MIL")),
            "owned_locations_count": _block_item_count(_first_block(block, "owned_locations")),
            "controlled_locations_count": _block_item_count(
                _first_block(block, "controlled_locations")
            ),
            "core_locations_count": _block_item_count(_first_block(block, "core_locations")),
        }
    return rows


def _subject_relationships_from_raw(section: str | None) -> dict[int, dict[str, int | str | None]]:
    rows: dict[int, dict[str, int | str | None]] = {}
    if not section:
        return rows
    index = 0
    while True:
        match = _DEPENDENCY_RE.search(section, index)
        if match is None:
            return rows
        open_index = section.find("{", match.start())
        if open_index < 0:
            return rows
        try:
            close_index = _matching_brace(section, open_index)
        except ValueError:
            index = open_index + 1
            continue
        block = section[open_index + 1 : close_index]
        overlord_id = _scalar_int(_first_scalar(block, "first"))
        subject_id = _scalar_int(_first_scalar(block, "second"))
        subject_type = _subject_type_from_dependency(block)
        if overlord_id is not None and subject_id is not None and subject_type:
            rows[subject_id] = {
                "overlord_country_id": overlord_id,
                "subject_type": subject_type,
            }
        index = close_index + 1


def _subject_type_from_dependency(block: str) -> str | None:
    match = _SUBJECT_TYPE_RE.search(block)
    if match is None:
        return None
    value = match.group(1).strip()
    if len(value) >= 2 and value[0] == '"' and value[-1] == '"':
        return value[1:-1]
    return value


def _provinces_from_raw(section: str | None) -> dict[int, str | None]:
    rows: dict[int, str | None] = {}
    database = _database_body(section)
    if database is None:
        return rows
    for item_id, block in _iter_id_blocks(database):
        rows[item_id] = _first_scalar(block, "province_definition")
    return rows


def _database_body(section: str | None) -> str | None:
    if not section:
        return None
    match = _DATABASE_RE.search(section)
    if not match:
        return None
    open_index = section.find("{", match.start())
    if open_index < 0:
        return None
    try:
        close_index = _matching_brace(section, open_index)
    except ValueError:
        return None
    return section[open_index + 1 : close_index]


def _iter_id_blocks(text: str) -> list[tuple[int, str]]:
    result: list[tuple[int, str]] = []
    index = 0
    while True:
        match = _ID_BLOCK_RE.search(text, index)
        if match is None:
            return result
        open_index = text.find("{", match.start())
        if open_index < 0:
            return result
        try:
            close_index = _matching_brace(text, open_index)
        except ValueError:
            index = match.end()
            continue
        result.append((int(match.group(1)), text[open_index + 1 : close_index]))
        index = close_index + 1


def _first_scalar(text: str, key: str) -> str | None:
    match = re.compile(_SCALAR_RE.pattern.format(key=re.escape(key))).search(text)
    if match is None:
        return None
    value = match.group(1).strip()
    if len(value) >= 2 and value[0] == '"' and value[-1] == '"':
        return value[1:-1]
    return value


def _first_block(text: str, key: str) -> str | None:
    match = re.compile(rf"(?m)(?:^|\s){re.escape(key)}\s*=\s*\{{").search(text)
    if match is None:
        return None
    open_index = text.find("{", match.start())
    if open_index < 0:
        return None
    try:
        close_index = _matching_brace(text, open_index)
    except ValueError:
        return None
    return text[open_index + 1 : close_index]


def _block_item_count(text: str | None) -> int:
    if not text:
        return 0
    return sum(1 for item in re.split(r"\s+", text.strip()) if item)


def _scalar_int(value: Any) -> int | None:
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _scalar_float(value: Any) -> float | None:
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _matching_brace(text: str, open_index: int) -> int:
    if _native.native is not None:
        return _native.native.matching_brace(text, open_index)
    depth = 0
    index = open_index
    in_string = False
    while index < len(text):
        char = text[index]
        if in_string:
            if char == "\\":
                index += 2
                continue
            if char == '"':
                in_string = False
            index += 1
            continue
        if char == '"':
            in_string = True
        elif char == "{":
            depth += 1
        elif char == "}":
            depth -= 1
            if depth == 0:
                return index
        index += 1
    raise ValueError(f"Unterminated block at offset {open_index}.")
