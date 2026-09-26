"""Country reference data shared by the savegame engine output and the countries table."""

from __future__ import annotations

from dataclasses import dataclass, field

CountryMetadataValue = str | float | int | bool | None


@dataclass(frozen=True)
class SaveReferenceMaps:
    population_sizes: dict[int, float] = field(default_factory=dict)
    population: dict[int, dict[str, str | float | None]] = field(default_factory=dict)
    countries: dict[int, dict[str, CountryMetadataValue]] = field(default_factory=dict)
    provinces: dict[int, str | None] = field(default_factory=dict)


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
