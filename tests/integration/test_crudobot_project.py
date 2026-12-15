# ABOUTME: Regression tests for !crudoproject customer lookup against the local Supabase stack.
# ABOUTME: Bug #400: a customer name followed by the job name must offer the existing customer.
import pytest

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

AUTHOR_ID = 900000000000000001
CHANNEL_ID = 910000000000000001

CUSTOMER = "Quill Rafter 71"
QUERY = "Quill Rafter 71 shed assembly"


def _contacts_named(db, name):
    return db.table("chisme_contacts").select("*").eq("name", name).execute().data


def _projects_named(db, name):
    return db.table("crudo_projects").select("*").eq("project_name", name).execute().data


def _count(db, table):
    return len(db.table(table).select("id").execute().data)


async def _run_crudoproject(crudo_bot, make_ctx, script_replies, query, replies):
    ctx = make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_ID)
    unused = script_replies(crudo_bot, ctx, list(replies))
    await crudo_bot.get_command("crudoproject").callback(ctx, customer_query=query)
    return unused, ctx


async def test_crudoproject_offers_existing_customer_when_job_name_is_appended(
    crudo_bot, make_ctx, script_replies, factories, db
):
    contact = factories.chisme_contact(CUSTOMER)

    # "1" picks the existing customer, "skip" leaves the punch list empty, "5" exits.
    unused, ctx = await _run_crudoproject(
        crudo_bot, make_ctx, script_replies, QUERY, ["1", "shed assembly", "skip", "5"]
    )

    assert unused == []
    assert f"I couldn't find a Chisme customer matching `{QUERY}`, but I found:" in ctx.sent_text
    assert f"2. Create `{QUERY}` as a new customer" in ctx.sent_text
    assert _contacts_named(db, QUERY) == []
    projects = _projects_named(db, "shed assembly")
    assert len(projects) == 1
    assert projects[0]["contact_id"] == contact["id"]


async def test_crudoproject_can_still_create_the_full_name_as_a_new_customer(
    crudo_bot, make_ctx, script_replies, factories, db
):
    factories.chisme_contact(CUSTOMER)

    unused, _ = await _run_crudoproject(
        crudo_bot, make_ctx, script_replies, QUERY, ["2", "shed assembly", "skip", "5"]
    )

    assert unused == []
    created = _contacts_named(db, QUERY)
    assert len(created) == 1
    projects = _projects_named(db, "shed assembly")
    assert len(projects) == 1
    assert projects[0]["contact_id"] == created[0]["id"]


async def test_crudoproject_invalid_menu_reply_creates_nothing(
    crudo_bot, make_ctx, script_replies, factories, db
):
    factories.chisme_contact(CUSTOMER)
    contacts_before = _count(db, "chisme_contacts")
    projects_before = _count(db, "crudo_projects")

    unused, ctx = await _run_crudoproject(crudo_bot, make_ctx, script_replies, QUERY, ["9"])

    assert unused == []
    assert "I couldn't match that selection." in ctx.sent_text
    assert _count(db, "chisme_contacts") == contacts_before
    assert _count(db, "crudo_projects") == projects_before


async def test_crudoproject_unknown_customer_keeps_yes_no_prompt(
    crudo_bot, make_ctx, script_replies, db
):
    query = "Zorro Plinth porch"

    unused, ctx = await _run_crudoproject(
        crudo_bot, make_ctx, script_replies, query, ["yes", "porch", "skip", "5"]
    )

    assert unused == []
    assert f"Create `{query}` as a new customer? Reply `yes` or `no`." in ctx.sent_text
    assert len(_contacts_named(db, query)) == 1


async def test_crudoproject_exact_customer_name_skips_the_menu(
    crudo_bot, make_ctx, script_replies, factories, db
):
    contact = factories.chisme_contact(CUSTOMER)

    unused, ctx = await _run_crudoproject(
        crudo_bot, make_ctx, script_replies, CUSTOMER, ["shed assembly", "skip", "5"]
    )

    assert unused == []
    assert "but I found:" not in ctx.sent_text
    projects = _projects_named(db, "shed assembly")
    assert len(projects) == 1
    assert projects[0]["contact_id"] == contact["id"]
