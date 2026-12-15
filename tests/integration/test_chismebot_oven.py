# ABOUTME: Regression tests for bug #53: viewing a card never changes it, every Oven move sets 100°,
# ABOUTME: one customer per burner, !cremove needs an Oven row, and the Stovetop takes 0-100.
import pytest

from .fakes import FakeMessage, get_listener

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

AUTHOR_ID = 900000000000000053
CHANNEL_ID = 910000000000000053
TODAY = "2031-01-15"
NO_ID = "00000000-0000-0000-0000-000000000000"


@pytest.fixture
def chismebot(bot_modules, monkeypatch):
    module = bot_modules["chismebot"]
    monkeypatch.setattr(module, "today_date", lambda: TODAY)
    monkeypatch.setattr(module, "now_iso", lambda: f"{TODAY}T10:00:00")
    return module


@pytest.fixture
def empty_oven(db):
    db.table("chisme_active").delete().neq("id", NO_ID).execute()


@pytest.fixture
def ctx(make_ctx):
    return make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_ID)


@pytest.fixture
def say(chisme_bot, ctx):
    listener = get_listener(chisme_bot, "handle_cremove_session")

    async def send(text):
        await listener(FakeMessage(text, ctx.author, ctx.channel, ctx.guild))
        return str(ctx.channel.sent[-1])

    return send


def _contact(db, contact_id):
    return db.table("chisme_contacts").select("*").eq("id", contact_id).execute().data[0]


def _oven(db):
    return db.table("chisme_active").select("contact_id, burner_position").execute().data


def _fill_oven(db, factories):
    contacts = [factories.chisme_contact(f"Burner Probe {n}", hotlist_temperature=100) for n in (1, 2, 3, 4)]
    for burner, contact in enumerate(contacts, 1):
        db.table("chisme_active").insert({"contact_id": contact["id"], "burner_position": burner}).execute()
    return contacts


async def test_hotlist_view_leaves_a_fridge_card_unchanged(chismebot, chisme_bot, ctx, db, factories):
    contact = factories.chisme_contact("Fridge Probe", hotlist_temperature=30, status="closed")

    await chisme_bot.get_command("hotlist").callback(ctx, raw="Fridge Probe")

    stored = _contact(db, contact["id"])
    assert stored["hotlist_temperature"] == 30
    assert stored["status"] == "closed"
    assert stored["updated_at"] == contact["updated_at"]
    assert db.table("chisme_journals").select("id").eq("contact_id", contact["id"]).execute().data == []
    assert "30°" in ctx.sent_text


async def test_cactive_sets_temperature_to_100(chismebot, chisme_bot, ctx, db, factories, empty_oven):
    contact = factories.chisme_contact("Cactive Probe", hotlist_temperature=60)

    await chisme_bot.get_command("cactive").callback(ctx, raw="Cactive Probe | reason: roof job")

    stored = _contact(db, contact["id"])
    assert stored["hotlist_temperature"] == 100
    assert stored["status"] == "active_project"
    assert stored["last_outcome"] == "Moved to Oven"
    assert _oven(db) == [{"contact_id": contact["id"], "burner_position": 1}]


async def test_cactive_refuses_a_burner_another_customer_holds(chismebot, chisme_bot, ctx, db, factories, empty_oven):
    holder = factories.chisme_contact("Holder Probe", hotlist_temperature=100)
    db.table("chisme_active").insert({"contact_id": holder["id"], "burner_position": 2}).execute()
    contact = factories.chisme_contact("Second Probe", hotlist_temperature=60)

    await chisme_bot.get_command("cactive").callback(ctx, raw="Second Probe | burner: 2")

    assert _oven(db) == [{"contact_id": holder["id"], "burner_position": 2}]
    assert _contact(db, contact["id"])["hotlist_temperature"] == 60
    assert "Holder Probe" in ctx.sent_text


async def test_cactive_refuses_when_all_burners_are_taken(chismebot, chisme_bot, ctx, db, factories, empty_oven):
    _fill_oven(db, factories)
    contact = factories.chisme_contact("Fifth Probe", hotlist_temperature=60)

    await chisme_bot.get_command("cactive").callback(ctx, raw="Fifth Probe")

    assert contact["id"] not in {r["contact_id"] for r in _oven(db)}
    assert _contact(db, contact["id"])["hotlist_temperature"] == 60
    assert "!cremove" in ctx.sent_text


async def test_cactive_on_a_customer_already_in_the_oven_keeps_their_burner(
    chismebot, chisme_bot, ctx, db, factories, empty_oven
):
    contacts = _fill_oven(db, factories)

    await chisme_bot.get_command("cactive").callback(ctx, raw="Burner Probe 3 | reason: new reason")

    assert {"contact_id": contacts[2]["id"], "burner_position": 3} in _oven(db)
    assert len(_oven(db)) == 4


async def test_next_available_burner_is_none_when_the_oven_is_full(chismebot, db, factories, empty_oven):
    contacts = _fill_oven(db, factories)

    assert chismebot.next_available_burner() is None
    assert chismebot.next_available_burner(contacts[1]["id"]) == 2


async def test_approved_step_refuses_when_the_oven_is_full(chismebot, chisme_bot, ctx, db, factories, empty_oven):
    _fill_oven(db, factories)
    contact = factories.chisme_contact("Approved Probe", hotlist_temperature=80)

    await chisme_bot.get_command("hotlist").callback(ctx, raw="Approved Probe approved")

    assert contact["id"] not in {r["contact_id"] for r in _oven(db)}
    assert _contact(db, contact["id"])["hotlist_temperature"] == 80


async def test_cremove_refuses_a_customer_not_in_the_oven(chismebot, chisme_bot, ctx, factories, empty_oven):
    earlier = factories.chisme_contact("Earlier Oven Probe", hotlist_temperature=100)
    chismebot.cremove_sessions[AUTHOR_ID] = {"contact": earlier, "step": "reason"}
    factories.chisme_contact("Stovetop Probe", hotlist_temperature=70)

    await chisme_bot.get_command("cremove").callback(ctx, lookup="Stovetop Probe")

    assert AUTHOR_ID not in chismebot.cremove_sessions
    assert "not in the Oven" in ctx.sent_text


async def test_stovetop_temperature_100_moves_the_customer_to_the_oven(
    chismebot, chisme_bot, ctx, say, db, factories, empty_oven
):
    contact = factories.chisme_contact("Stove Temp Probe", hotlist_temperature=70)
    chismebot.stovetop_sessions[AUTHOR_ID] = {"step": "temperature", "contact_id": contact["id"]}

    reply = await say("100")

    stored = _contact(db, contact["id"])
    assert stored["hotlist_temperature"] == 100
    assert stored["status"] == "active_project"
    assert stored["last_outcome"] == "Temperature changed to 100°."
    assert _oven(db) == [{"contact_id": contact["id"], "burner_position": 1}]
    assert "Oven" in reply
