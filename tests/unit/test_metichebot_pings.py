# ABOUTME: Unit tests for Metichebot's Que Onda ping helpers: session ownership, mentions and activity (bug #1).
# ABOUTME: Pure functions only; the loop, commands and Supabase writes are covered in tests/integration.
HEAVEN_ID = 823352347715174421
DANIEL_ID = 532299697843601419
UNKNOWN_ID = 100000000000000001
CHANNEL_ID = 910000000000000011


def _session(metichebot, person="Heaven"):
    return metichebot.TimeSession(
        channel_id=CHANNEL_ID,
        person=person,
        date_iso="2031-01-15",
        date_label="Jan 15",
        last_timestamp="2031-01-15T10:00:00-06:00",
    )


def _ping(person="Heaven", user_id=str(HEAVEN_ID), prompt="¿Qué onda?"):
    return {"channel_id": str(CHANNEL_ID), "person": person, "user_id": user_id, "prompt": prompt}


def test_ping_owner_session_none_when_channel_has_no_session(metichebot):
    assert metichebot.ping_owner_session(_ping(), {}) is None


def test_ping_owner_session_none_when_session_belongs_to_other_person(metichebot):
    sessions = {CHANNEL_ID: _session(metichebot, person="Daniel")}

    assert metichebot.ping_owner_session(_ping(person="Heaven"), sessions) is None


def test_ping_owner_session_none_for_legacy_row_without_person(metichebot):
    sessions = {CHANNEL_ID: _session(metichebot)}

    assert metichebot.ping_owner_session(_ping(person=None), sessions) is None


def test_ping_owner_session_returns_matching_session(metichebot):
    session = _session(metichebot)

    assert metichebot.ping_owner_session(_ping(), {CHANNEL_ID: session}) is session


def test_format_ping_prompt_mentions_user_id(metichebot):
    text = metichebot.format_ping_prompt(_ping(user_id="823352347715174421", prompt="¿Qué onda?"))

    assert text == "<@823352347715174421> ¿Qué onda?"


def test_format_ping_prompt_without_numeric_user_id_has_no_mention_and_default_prompt(metichebot):
    for user_id in (None, "Heaven", ""):
        text = metichebot.format_ping_prompt(_ping(user_id=user_id, prompt=None))

        assert "<@" not in text
        assert text == "¿Qué onda? What changed since the last time marker?"


def test_orphaned_notice_mentions_user_and_points_to_mtoday(metichebot):
    text = metichebot.format_orphaned_ping_notice(_ping())

    assert text.startswith(f"<@{HEAVEN_ID}> ")
    assert "!mtoday" in text
    assert "pings" in text


def test_counts_as_session_activity_only_for_owner(metichebot):
    session = _session(metichebot, person="Heaven")

    assert metichebot.counts_as_session_activity(session, HEAVEN_ID) is True
    assert metichebot.counts_as_session_activity(session, DANIEL_ID) is False
    assert metichebot.counts_as_session_activity(session, UNKNOWN_ID) is False
