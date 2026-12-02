# ABOUTME: Pins which daily_tasks calendar key each Metichebot person resolves to (bug #4).
# ABOUTME: An unmapped Discord account must get a key of its own, never Heaven's; imports through the `metichebot` fixture.
import pytest

UNMAPPED_ID = 900000000000000004


@pytest.mark.parametrize(
    ("person", "key"),
    [("Heaven", "heaven"), ("Handley Man", "handley_man")],
)
def test_known_person_gets_their_calendar_key(metichebot, person, key):
    assert metichebot.calendar_key_for_person(person) == key


def test_unknown_discord_user_gets_own_key(metichebot):
    key = metichebot.calendar_key_for_person(f"UNKNOWN:{UNMAPPED_ID}")

    assert key == f"unknown:{UNMAPPED_ID}"


@pytest.mark.parametrize("person", ["Unassigned", "", "UNKNOWN:", "UNKNOWN:abc"])
def test_unmapped_name_has_no_key(metichebot, person):
    assert metichebot.calendar_key_for_person(person) is None


def test_get_person_from_discord_round_trips_to_own_key(metichebot):
    person = metichebot.get_person_from_discord(UNMAPPED_ID)

    assert metichebot.calendar_key_for_person(person) == f"unknown:{UNMAPPED_ID}"
