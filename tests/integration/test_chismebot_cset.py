# ABOUTME: Regression tests for bug #17: !cset stores phones as digits only, never creates an empty card,
# ABOUTME: and find_contacts treats % and _ in a lookup as plain characters.
import pytest

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

AUTHOR_ID = 900000000000000017
CHANNEL_ID = 910000000000000017
TODAY = "2031-01-15"


@pytest.fixture
def chismebot(bot_modules, monkeypatch):
    module = bot_modules["chismebot"]
    # The helpers stamp rows with naive local time; pin it so nothing depends on the wall clock.
    monkeypatch.setattr(module, "today_date", lambda: TODAY)
    monkeypatch.setattr(module, "now_iso", lambda: f"{TODAY}T10:00:00")
    return module


@pytest.fixture
def ctx(make_ctx):
    return make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_ID)


def _contacts_named(db, name):
    return db.table("chisme_contacts").select("*").eq("name", name).execute().data


async def test_cset_stores_phone_digits_so_later_lookups_find_the_card(chismebot, chisme_bot, ctx, db):
    await cset_cmd(chisme_bot)(ctx, raw="Cset Probe Phone | phone: (210) 555-0177")
    [card] = _contacts_named(db, "Cset Probe Phone")
    assert card["phone"] == "2105550177"
    assert [c["id"] for c in chismebot.find_contacts("210.555.0177")] == [card["id"]]

    # A digit lookup reaches the same card instead of making a second one.
    await cset_cmd(chisme_bot)(ctx, raw="210-555-0177 | email: probe@example.test")

    rows = db.table("chisme_contacts").select("*").eq("phone", "2105550177").execute().data
    assert [(r["id"], r["email"]) for r in rows] == [(card["id"], "probe@example.test")]


async def test_cset_drops_a_phone_with_no_digits(chismebot, chisme_bot, ctx, db, factories):
    card = factories.chisme_contact("Cset Probe Nodigits", phone="2105550178")

    await cset_cmd(chisme_bot)(ctx, raw="Cset Probe Nodigits | phone: ask her | email: nd@example.test")

    [stored] = _contacts_named(db, "Cset Probe Nodigits")
    assert stored["id"] == card["id"]
    assert stored["phone"] == "2105550178"
    assert stored["email"] == "nd@example.test"


async def test_cset_without_fields_does_not_create_a_card(chismebot, chisme_bot, ctx, db):
    await cset_cmd(chisme_bot)(ctx, raw="Cset Probe Empty")

    assert _contacts_named(db, "Cset Probe Empty") == []
    assert "No update fields found" in str(ctx.channel.sent[-1])


async def test_find_contacts_treats_like_wildcards_as_plain_text(chismebot, factories):
    underscore = factories.chisme_contact("Cset_Probe Wild")
    factories.chisme_contact("CsetXProbe Wild")
    percent = factories.chisme_contact("Cset 100% Probe")
    factories.chisme_contact("Cset 100 Probe Other")

    assert [c["id"] for c in chismebot.find_contacts("Cset_Probe")] == [underscore["id"]]
    assert [c["id"] for c in chismebot.find_contacts("100%")] == [percent["id"]]


async def test_cset_short_phone_is_found_again_by_its_digits(chismebot, chisme_bot, ctx, db):
    await cset_cmd(chisme_bot)(ctx, raw="Cset Probe Short | phone: 555-0179")
    [card] = _contacts_named(db, "Cset Probe Short")
    assert card["phone"] == "5550179"

    await cset_cmd(chisme_bot)(ctx, raw="555 0179 | email: short@example.test")

    rows = db.table("chisme_contacts").select("*").eq("phone", "5550179").execute().data
    assert [(r["id"], r["email"]) for r in rows] == [(card["id"], "short@example.test")]


async def test_cset_number_only_lookup_creates_a_card_that_keeps_the_number(chismebot, chisme_bot, ctx, db):
    await cset_cmd(chisme_bot)(ctx, raw="555-0180 | email: first@example.test")
    [card] = db.table("chisme_contacts").select("*").eq("name", "555-0180").execute().data
    assert card["phone"] == "5550180"

    await cset_cmd(chisme_bot)(ctx, raw="(555) 0180 | address: 1 Probe St")

    rows = db.table("chisme_contacts").select("*").eq("phone", "5550180").execute().data
    assert [(r["id"], r["address"]) for r in rows] == [(card["id"], "1 Probe St")]


def test_find_contacts_short_number_is_a_name_lookup(chismebot, factories):
    factories.chisme_contact("Cset Probe Digits", phone="2105550181")
    unit = factories.chisme_contact("Cset Probe Unit 55")

    assert [c["id"] for c in chismebot.find_contacts("55")] == [unit["id"]]


def cset_cmd(bot):
    return bot.get_command("cset").callback
