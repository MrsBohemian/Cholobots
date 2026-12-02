# ABOUTME: Unit tests for the Chismebot session snapshot helpers used by the listener failure guard.
# ABOUTME: A failing step must leave every session entry as it was before the message, including popped ones.


def test_snapshot_restore_user_sessions_round_trip(chismebot):
    uid = 111
    chismebot.lead_processing_sessions[uid] = {"step": "add_lead_note", "leads": [{"id": 1}]}
    chismebot.chisme_sessions[uid] = {"step": "name"}
    snapshot = chismebot.snapshot_user_sessions(uid)

    chismebot.lead_processing_sessions[uid]["step"] = "lead_menu"
    chismebot.lead_processing_sessions[uid]["leads"].clear()
    chismebot.chisme_sessions.pop(uid)
    chismebot.stovetop_sessions[uid] = {"step": "stray"}
    chismebot.restore_user_sessions(uid, snapshot)

    assert chismebot.lead_processing_sessions[uid] == {"step": "add_lead_note", "leads": [{"id": 1}]}
    assert chismebot.chisme_sessions[uid] == {"step": "name"}
    assert uid not in chismebot.stovetop_sessions


def test_snapshot_does_not_alias_live_sessions(chismebot):
    uid = 112
    chismebot.lead_sessions[uid] = {"notes": ["a"]}
    snapshot = chismebot.snapshot_user_sessions(uid)
    chismebot.lead_sessions[uid]["notes"].append("b")
    chismebot.restore_user_sessions(uid, snapshot)
    assert chismebot.lead_sessions[uid] == {"notes": ["a"]}


def test_snapshot_ignores_other_users(chismebot):
    chismebot.lead_sessions[1] = {"notes": []}
    snapshot = chismebot.snapshot_user_sessions(2)
    assert snapshot == [None] * len(chismebot.SESSION_FLOWS)


def test_chisme_flow_noun_follows_listener_order(chismebot):
    uid = 113
    chismebot.cremove_sessions[uid] = {}
    chismebot.stovetop_sessions[uid] = {"x": 1}
    chismebot.lead_sessions[uid] = {"notes": []}
    assert chismebot.chisme_flow_noun(chismebot.snapshot_user_sessions(uid)) == "lead"
    chismebot.lead_sessions.pop(uid)
    assert chismebot.chisme_flow_noun(chismebot.snapshot_user_sessions(uid)) == "stovetop entry"


def test_chisme_flow_noun_none_without_session(chismebot):
    assert chismebot.chisme_flow_noun(chismebot.snapshot_user_sessions(114)) is None
