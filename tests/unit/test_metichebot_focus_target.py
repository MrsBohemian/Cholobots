# ABOUTME: Pins the switch/resume target helpers: a punch-list step first on a job-linked day, else today's list.
# ABOUTME: bind_focus_to_crudo points labor at the step, or leaves the job for a non-step focus. No Supabase.
import pytest

TASKS = [
    {"id": "t1", "task_name": "Tile floor", "status": "pending"},
    {"id": "t2", "task_name": "Grout", "status": "pending"},
]


def _session(metichebot, **fields):
    session = metichebot.TimeSession(
        channel_id=1,
        person="Heaven",
        date_iso="2031-01-15",
        date_label="Jan 15",
        last_timestamp="2031-01-15T10:00:00-06:00",
        setup_complete=True,
    )
    for name, value in fields.items():
        setattr(session, name, value)
    return session


@pytest.fixture
def fetch_calls(metichebot, monkeypatch):
    calls = []

    def fake_fetch(project_id, include_completed=True):
        calls.append(project_id)
        return [dict(task) for task in TASKS]

    monkeypatch.setattr(metichebot, "fetch_crudo_project_tasks", fake_fetch)
    return calls


def test_resolve_focus_target_picks_step_by_number_when_job_linked(metichebot, fetch_calls):
    session = _session(metichebot, crudo_project_id="project-1")

    target, crudo_task = metichebot.resolve_focus_target(session, "2")

    assert target == "Grout"
    assert crudo_task is not None and crudo_task["id"] == "t2"


def test_resolve_focus_target_picks_step_by_name_when_job_linked(metichebot, fetch_calls):
    session = _session(metichebot, crudo_project_id="project-1")

    target, crudo_task = metichebot.resolve_focus_target(session, "grout")

    assert target == "Grout"
    assert crudo_task is not None and crudo_task["id"] == "t2"


def test_resolve_focus_target_falls_back_to_todays_list(metichebot, fetch_calls):
    session = _session(metichebot, daily_tasks=["a", "b"])

    target, crudo_task = metichebot.resolve_focus_target(session, "2")

    assert (target, crudo_task) == ("b", None)
    assert fetch_calls == []


def test_bind_focus_to_crudo_sets_step(metichebot):
    session = _session(
        metichebot,
        crudo_project_id="project-1",
        crudo_project_name="Kitchen",
        crudo_task_id="t1",
        crudo_task_name="Tile floor",
    )

    metichebot.bind_focus_to_crudo(session, TASKS[1])

    assert (session.crudo_project_id, session.crudo_project_name) == ("project-1", "Kitchen")
    assert (session.crudo_task_id, session.crudo_task_name) == ("t2", "Grout")


def test_bind_focus_to_crudo_without_step_leaves_project(metichebot):
    session = _session(
        metichebot,
        crudo_project_id="project-1",
        crudo_project_name="Kitchen",
        crudo_task_id="t1",
        crudo_task_name="Tile floor",
    )

    metichebot.bind_focus_to_crudo(session, None)

    assert session.crudo_project_id is None
    assert session.crudo_project_name is None
    assert session.crudo_task_id is None
    assert session.crudo_task_name is None
