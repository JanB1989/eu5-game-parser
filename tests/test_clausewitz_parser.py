from eu5gameparser.clausewitz.parser import parse_text
from eu5gameparser.clausewitz.syntax import CList


def test_parser_handles_comments_nested_lists_repeated_keys_and_comparisons() -> None:
    document = parse_text(
        """
        # comment
        building = {
            name = "Stone Mason"
            repeated = one
            repeated = two
            active = yes
            amount = -1.5
            list = { alpha beta }
            trigger = {
                num_roads > 0
            }
        }
        """
    )

    building = document.entries[0].value
    assert isinstance(building, CList)
    assert building.first("name") == "Stone Mason"
    assert building.values("repeated") == ["one", "two"]
    assert building.first("active") is True
    assert building.first("amount") == -1.5

    list_value = building.first("list")
    assert isinstance(list_value, CList)
    assert list_value.items == ["alpha", "beta"]

    trigger = building.first("trigger")
    assert isinstance(trigger, CList)
    assert trigger.entries[0].key == "num_roads"
    assert trigger.entries[0].op == ">"
    assert trigger.entries[0].value == 0


def test_parser_reads_inline_math_with_spaces_as_one_value() -> None:
    document = parse_text(
        """
        @usa_canton_height = @[ 1 / 13 * 7 ]
        coa = {
            instance = { scale = { @[half * 0.75] @[ ( 333 / 768 ) + 0.001 ] } }
        }
        """
    )

    assert document.entries[0].key == "@usa_canton_height"
    assert document.entries[0].value == "@[ 1 / 13 * 7 ]"
    coa = document.entries[1].value
    assert isinstance(coa, CList)
    scale = coa.first("instance").first("scale")
    assert scale.items == ["@[half * 0.75]", "@[ ( 333 / 768 ) + 0.001 ]"]


def test_parser_keeps_the_name_of_file_local_scripted_triggers_and_effects() -> None:
    document = parse_text(
        """
        namespace = flavor_iberian_union
        scripted_trigger is_iberian_wedding_crown = { always = yes }
        scripted_effect crown_effect = { add_prestige = 1 }
        flavor_iberian_union.1 = { type = country_event }
        """
    )

    assert [entry.key for entry in document.entries] == [
        "namespace",
        "scripted_trigger is_iberian_wedding_crown",
        "scripted_effect crown_effect",
        "flavor_iberian_union.1",
    ]


def test_parser_treats_control_separator_as_whitespace() -> None:
    document = parse_text("root = { value_flow = malformed\x1f market_parent = 14577 }")

    root = document.entries[0].value
    assert isinstance(root, CList)
    assert root.first("value_flow") == "malformed"
    assert root.first("market_parent") == 14577
