import asyncio
import copy
import hashlib
import os
import re
import sys
import threading
import uuid
from contextlib import nullcontext
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple, TypedDict, cast
from zoneinfo import ZoneInfo

from discord.abc import Messageable
from discord.ext import commands

from openai import omit
from postgrest.exceptions import APIError

from bots.errors import is_delivery_error, listener_failure_reply, log_failure, new_ref, safe_send
from config import AI_SETTINGS, client
from bots import clock
from supabase import PostgrestAPIResponse, create_client


SUPABASE_URL = os.getenv("SUPABASE_URL", "")
SUPABASE_KEY = os.getenv("SUPABASE_SERVICE_ROLE_KEY", "")
supabase = create_client(SUPABASE_URL, SUPABASE_KEY)

Row = Dict[str, Any]


def response_rows(response: PostgrestAPIResponse) -> List[Row]:
    """Rows of a table query. PostgREST types them as JSON, but table rows are always objects."""
    return cast(List[Row], response.data or [])


# Multi-step Discord sessions, keyed by Discord user id. Each flow adds keys as its steps advance.
Session = Dict[str, Any]
cremove_sessions: Dict[int, Session] = {}
hotlist_note_sessions: Dict[int, Session] = {}
stovetop_sessions: Dict[int, Session] = {}
chisme_sessions: Dict[int, Session] = {}
lead_sessions: Dict[int, Session] = {}
lead_processing_sessions: Dict[int, Session] = {}

# A capture whose owner has been silent this long no longer hides its row from the Lead Inbox, so an
# abandoned !lead (sessions never expire) can still be processed. Typing again hides it once more.
# The hold is stored on the row (chisme_leads.capture_open_until), so every process and a restart see it.
CAPTURE_IDLE_SECONDS = 60 * 60

# The Supabase calls run in worker threads, and lead promotion is a read-then-insert with no unique
# constraint behind it, so concurrent callers in this process are serialized here.
_promotion_lock = threading.Lock()


# ------------------------------------------------------------
# Basic helpers
# ------------------------------------------------------------

def local_today() -> date:
    return clock.today()


def today_date() -> str:
    return local_today().isoformat()


def now_iso() -> str:
    return datetime.now().isoformat()


def short(text: Optional[str], limit: int = 220) -> str:
    text = (text or "").replace("\n", " · ").strip()
    return text[:limit] + ("..." if len(text) > limit else "")


async def send_long(ctx: Messageable, text: object, limit: int = 1900) -> None:
    text = str(text or "").strip() or "(empty)"
    for i in range(0, len(text), limit):
        await ctx.send(text[i:i + limit])


def phone_digits(text: Optional[str]) -> Optional[str]:
    m = re.search(r"(\(?\d{3}\)?[-.\s]?\d{3}[-.\s]?\d{4})", text or "")
    return re.sub(r"\D", "", m.group(1)) if m else None


def normalize_phone(text: Optional[str]) -> Optional[str]:
    """Digits only, the way every other Rolodex write stores a phone; None when there are no digits."""
    return phone_digits(text) or re.sub(r"\D", "", text or "") or None


def lookup_phone(text: Optional[str]) -> Optional[str]:
    """The phone in a lookup; a lookup that is only a number keeps all its digits, as normalize_phone stores it.
    Under 7 digits is too short to match phones by substring, so it stays a name lookup."""
    digits = re.sub(r"\D", "", text or "")
    if len(digits) >= 7 and re.fullmatch(r"[\d\s().+-]+", (text or "").strip()):
        return normalize_phone(text)
    return phone_digits(text)


def ilike_literal(text: str) -> str:
    """Escape LIKE wildcards so a lookup's % and _ match themselves."""
    return text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def split_lookup_note(raw: Optional[str]) -> Tuple[str, Optional[str]]:
    raw = (raw or "").strip()
    if "|" in raw:
        lookup, note = raw.split("|", 1)
        return lookup.strip(), note.strip()
    return raw, None


def extract_followup_date(text: Optional[str]) -> Optional[str]:
    text = text or ""

    m = re.search(r"follow[\s-]*up\s*(?:on)?\s*(\d{4}-\d{2}-\d{2})", text, re.I)
    if m:
        return m.group(1)

    if "tomorrow" in text.lower():
        return (local_today() + timedelta(days=1)).isoformat()

    if "next week" in text.lower():
        return (local_today() + timedelta(days=7)).isoformat()

    return None


def parse_followup_response(text: Optional[str]) -> Optional[str]:
    text = (text or "").strip().lower()

    if not text or text in {"none", "no", "no follow-up", "no followup", "5"}:
        return None

    if text == "1" or "tomorrow" in text:
        return (local_today() + timedelta(days=1)).isoformat()

    if text == "2" or "next week" in text:
        return (local_today() + timedelta(days=7)).isoformat()

    if text == "3" or "two weeks" in text or "2 weeks" in text:
        return (local_today() + timedelta(days=14)).isoformat()

    for fmt in ("%Y-%m-%d", "%m/%d/%Y", "%m/%d/%y"):
        try:
            return datetime.strptime(text, fmt).date().isoformat()
        except ValueError:
            pass

    return None


# ------------------------------------------------------------
# Hot List 2.0 workflow
# ------------------------------------------------------------

class HotlistStage(TypedDict):
    temp: int
    stage: str
    next_action: str
    journal: str
    prompt_for_notes: bool


HOTLIST_STAGES: Dict[str, HotlistStage] = {
    "sitevisit": {
        "temp": 60,
        "stage": "Site Visit Completed",
        "next_action": "Write estimate notes",
        "journal": "Completed site visit.\n\nNext step:\nWrite estimate notes.",
        "prompt_for_notes": True,
    },
    "notes": {
        "temp": 70,
        "stage": "Estimate Ready",
        "next_action": "Send estimate",
        "journal": "Estimate notes completed.\n\nNext step:\nSend estimate.",
        "prompt_for_notes": False,
    },
    "sent": {
        "temp": 80,
        "stage": "Estimate Sent",
        "next_action": "Follow up",
        "journal": "Estimate sent.\n\nNext step:\nFollow up.",
        "prompt_for_notes": False,
    },
    "followup": {
        "temp": 90,
        "stage": "Follow-up Completed",
        "next_action": "Await approval",
        "journal": "Follow-up completed.\n\nNext step:\nAwait approval.",
        "prompt_for_notes": False,
    },
    "approved": {
        "temp": 100,
        "stage": "Estimate Approved",
        "next_action": "Move to Oven",
        "journal": "Estimate approved.\n\nCustomer is ready to become an active project.",
        "prompt_for_notes": False,
    },
}


def temp_bar(temp: Optional[int]) -> str:
    filled = max(0, min(10, int(temp or 0) // 10))
    return "█" * filled + "□" * (10 - filled)


def increment_customer_communication_loadbar(created_by: Optional[str] = None) -> None:
    # TODO: connect this to your existing daily load bar table.
    # Rule: only call this when a hotlist workflow stage advances.
    pass


# ------------------------------------------------------------
# Rolodex / contact helpers
# ------------------------------------------------------------

def find_contacts(lookup: Optional[str], limit: int = 5) -> List[Row]:
    lookup = (lookup or "").strip()
    if not lookup:
        return []

    phone = lookup_phone(lookup)

    if phone:
        rows = response_rows(
            supabase.table("chisme_contacts")
            .select("*")
            .ilike("phone", f"%{phone}%")
            .limit(limit)
            .execute()
        )
        if rows:
            return rows

    return response_rows(
        supabase.table("chisme_contacts")
        .select("*")
        .ilike("name", f"%{ilike_literal(lookup)}%")
        .limit(limit)
        .execute()
    )


# Returns the row, or None if PostgREST returned none. No return annotation: callers dereference it unchecked,
# and that path is unreachable (see story #209).
def create_contact_stub(label: str, raw_note: str = ""):
    phone = lookup_phone(label) or phone_digits(raw_note)
    name = label.strip() or phone or "Unknown customer"

    rows = response_rows(
        supabase.table("chisme_contacts")
        .insert({
            "name": name,
            "source": "chismebot",
            "phone": phone,
            "status": "lead",
            "hotlist_temperature": 50,
            "pipeline_stage": "New Lead",
            "next_action": "Contact customer / schedule site visit",
            "chisme_summary": f"Placeholder Rolodex card created from: {raw_note or label}",
            "updated_at": now_iso(),
        })
        .execute()
    )

    contact = rows[0] if rows else None
    if contact:
        ensure_journal(contact["id"])
    return contact


def format_match_list(matches: List[Row]) -> str:
    lines = ["I found multiple possible Rolodex cards:\n"]
    for i, c in enumerate(matches, 1):
        lines.append(
            f"{i}. **{c.get('name')}** — "
            f"{c.get('phone') or 'no phone'} — "
            f"{c.get('address') or c.get('source') or 'no clue'}"
        )
    lines.append("\nUse a more specific lookup, like phone number or address clue.")
    return "\n".join(lines)


# ------------------------------------------------------------
# Journal helpers
# ------------------------------------------------------------

def _journal_for(contact_id: Any) -> Optional[Row]:
    # Oldest first, the journal the bug #378 migration keeps when it merges a contact's duplicates.
    existing = response_rows(
        supabase.table("chisme_journals")
        .select("*")
        .eq("contact_id", contact_id)
        .order("created_at")
        .order("id")
        .limit(1)
        .execute()
    )
    return existing[0] if existing else None


def ensure_journal(contact_id: Any) -> Optional[Row]:
    existing = _journal_for(contact_id)
    if existing:
        return existing

    try:
        rows = response_rows(
            supabase.table("chisme_journals")
            .insert({"contact_id": contact_id})
            .execute()
        )
    except APIError as exc:
        # Another writer created this contact's journal after the lookup (unique contact_id, bug #378).
        if exc.code != "23505":
            raise
        return _journal_for(contact_id)

    return rows[0] if rows else None


def get_journal(contact_id: Any, limit: int = 10, create: bool = True) -> Tuple[Optional[Row], List[Row]]:
    if create:
        journal = ensure_journal(contact_id)
    else:
        existing = response_rows(
            supabase.table("chisme_journals")
            .select("*")
            .eq("contact_id", contact_id)
            .limit(1)
            .execute()
        )
        journal = existing[0] if existing else None
    if not journal:
        return None, []

    notes = response_rows(
        supabase.table("chisme_notes")
        .select("*")
        .eq("journal_id", journal["id"])
        .order("created_at", desc=True)
        .limit(limit)
        .execute()
    )

    return journal, notes


# The stored summary's length cap. When the AI rewrite is unavailable the note is appended and the oldest text
# is cut, so the newest note always survives (bug #11).
SUMMARY_MAX_CHARS = 1800
# Reasoning models count their hidden reasoning against this cap; at 500 gpt-5-mini often ran out before writing
# any summary and returned empty content (bug #11). ~450 tokens of output plus room to think.
SUMMARY_MAX_COMPLETION_TOKENS = 4000
# Note types a person wrote. Bot-generated events (callbacks, temperature, pipeline and burner moves, Rolodex
# edits) still land in the journal but do not pay for an AI rewrite of the summary.
SUMMARIZED_NOTE_TYPES = frozenset({"chisme", "lead", "site_visit_notes", "active_removed"})


def appended_summary(existing: str, note: str) -> str:
    return (existing + "\n" + note).strip()[-SUMMARY_MAX_CHARS:]


def synthesize_summary(contact: Row, note: str) -> str:
    existing = contact.get("chisme_summary") or ""

    try:
        effort = AI_SETTINGS.summary_reasoning_effort
        resp = client.chat.completions.create(
            model=AI_SETTINGS.summary_model,
            messages=[
                {
                    "role": "system",
                    "content": (
                        "Update a practical contractor customer summary. "
                        "Use only known facts. Do not invent. "
                        "Make it useful for future calls, estimates, and subcontractor handoffs. "
                        f"Keep it under {SUMMARY_MAX_CHARS} characters."
                    ),
                },
                {
                    "role": "user",
                    "content": (
                        f"Customer: {contact.get('name')}\n"
                        f"Old summary:\n{existing}\n\n"
                        f"New chisme note:\n{note}"
                    ),
                },
            ],
            max_completion_tokens=SUMMARY_MAX_COMPLETION_TOKENS,
            reasoning_effort=effort if effort is not None else omit,
        )
        choice = resp.choices[0] if resp.choices else None
        text = ((choice.message.content or "") if choice else "").strip()
        if text:
            return text[:SUMMARY_MAX_CHARS]
        finish_reason = getattr(choice, "finish_reason", None) if choice else "no choices"
        print(
            f"[chismebot] empty summary for contact {contact.get('id')} "
            f"(model {AI_SETTINGS.summary_model}, finish_reason {finish_reason}); appended the note instead",
            file=sys.stderr,
            flush=True,
        )
    except Exception as exc:
        print(
            f"[chismebot] summary request for contact {contact.get('id')} failed: {exc!r}; appended the note instead",
            file=sys.stderr,
            flush=True,
        )
    return appended_summary(existing, note)


def insert_journal_note(journal: Row, contact_id: Any, note: str, created_by: Optional[str] = None,
                        note_type: str = "chisme", source: Optional[Tuple[str, str]] = None) -> Optional[Row]:
    row = {
        "journal_id": journal["id"],
        "contact_id": contact_id,
        "note_date": today_date(),
        "note_type": note_type,
        "note_text": note,
        "created_by": created_by,
    }
    if source:
        row["source_lead_id"], row["source_key"] = source
    rows = response_rows(supabase.table("chisme_notes").insert(row).execute())
    return rows[0] if rows else None


def insert_contact_note(contact_id: Any, note: str, created_by: Optional[str] = None,
                        note_type: str = "chisme") -> Optional[Row]:
    """Write one dated note into the contact's Chisme journal; touches nothing on the contact row."""
    journal = ensure_journal(contact_id)
    return insert_journal_note(journal, contact_id, note, created_by, note_type) if journal else None


def add_note(contact: Row, note: str, created_by: Optional[str] = None, note_type: str = "chisme") -> Optional[Row]:
    journal = ensure_journal(contact["id"])
    if not journal:
        return None

    row = insert_journal_note(journal, contact["id"], note, created_by, note_type)
    refresh_card_from_note(contact, note, note_type)
    return row


def refresh_card_from_note(contact: Row, note: str, note_type: str) -> None:
    """Fold a new note into the card: last contact and outcome, follow-up date, missing phone, and the
    summary when a person wrote the note (SUMMARIZED_NOTE_TYPES)."""
    followup = extract_followup_date(note)

    updates = {
        "last_contact_date": today_date(),
        "last_outcome": note[:500],
        "updated_at": now_iso(),
    }

    if note_type in SUMMARIZED_NOTE_TYPES:
        updates["chisme_summary"] = synthesize_summary(contact, note)

    phone = phone_digits(note)
    if phone and not contact.get("phone"):
        updates["phone"] = phone

    if followup:
        updates["next_followup_date"] = followup
        updates["next_contact_date"] = followup

    supabase.table("chisme_contacts").update(updates).eq("id", contact["id"]).execute()


# ------------------------------------------------------------
# Oven helpers
# ------------------------------------------------------------

def get_active() -> List[Row]:
    return response_rows(
        supabase.table("chisme_active")
        .select("*, chisme_contacts(*)")
        .order("burner_position", desc=False)
        .order("next_followup_date", desc=False)
        .execute()
    )


OVEN_BURNERS = (1, 2, 3, 4)
OVEN_FULL_REPLY = (
    "🔥 El Oven está lleno: all 4 burners are taken.\n"
    "Take a project out first with `!cremove Name`, then try again."
)


def next_available_burner(contact_id: Any = None) -> Optional[int]:
    """The contact's own burner if it is already in the Oven, else the first free one, else None."""
    rows = get_active()
    for r in rows:
        if contact_id is not None and r.get("contact_id") == contact_id and r.get("burner_position") in OVEN_BURNERS:
            return r.get("burner_position")
    used = {r.get("burner_position") for r in rows}
    for burner in OVEN_BURNERS:
        if burner not in used:
            return burner
    return None


def burner_holder(burner: int, contact_id: Any = None) -> Optional[Row]:
    """The Oven row of another contact on this burner, if any."""
    for r in get_active():
        if r.get("burner_position") == burner and r.get("contact_id") != contact_id:
            return r
    return None


def set_active(contact: Row, reason: Optional[str] = None, burner_position: int = 4, owner: str = "Daniel") -> None:
    followup = extract_followup_date(reason or "")
    existing = response_rows(
        supabase.table("chisme_active")
        .select("*")
        .eq("contact_id", contact["id"])
        .limit(1)
        .execute()
    )

    payload = {
        "contact_id": contact["id"],
        "active_reason": reason or "Active customer communication",
        "burner_position": burner_position,
        "next_followup_date": followup,
        "active_owner": owner,
        "updated_at": now_iso(),
    }

    if not existing:
        try:
            supabase.table("chisme_active").insert(payload).execute()
            return
        except APIError as exc:
            # Another writer added this contact's row after the lookup (unique contact_id, bug #195).
            if exc.code != "23505":
                raise
    supabase.table("chisme_active").update(payload).eq("contact_id", contact["id"]).execute()


# ------------------------------------------------------------
# Field parsing / manual updates
# ------------------------------------------------------------

def parse_fields(raw: str) -> Tuple[str, Dict[str, str]]:
    parts = [p.strip() for p in raw.split("|") if p.strip()]
    if not parts:
        return "", {}

    lookup = parts[0]
    updates = {}

    field_map = {
        "name": "name",
        "phone": "phone",
        "email": "email",
        "address": "address",
        "source": "source",
        "status": "status",
        "preferred": "preferred_contact_method",
        "preferred contact": "preferred_contact_method",
        "next": "next_action",
        "next action": "next_action",
        "followup": "next_followup_date",
        "follow up": "next_followup_date",
    }

    for p in parts[1:]:
        if ":" in p:
            key, value = p.split(":", 1)
        elif " " in p:
            key, value = p.split(" ", 1)
        else:
            continue

        key = key.strip().lower()
        value = value.strip()
        col = field_map.get(key)

        if col == "phone":
            value = normalize_phone(value) or ""

        if not col or not value:
            continue

        updates[col] = value

    updates["updated_at"] = now_iso()
    return lookup, updates


def derive_temperature_from_removal(reason_key: Optional[str], current_temp: int) -> int:
    if reason_key == "not_ready":
        return 50
    if reason_key == "not_responding":
        return 50
    if reason_key == "chose_someone_else":
        return 0
    if reason_key == "changed_mind":
        return 0
    if reason_key == "job_completed":
        return 25
    return current_temp


# ------------------------------------------------------------
# Hot List advancement
# ------------------------------------------------------------

async def advance_hotlist_customer(ctx: commands.Context, lookup: str, step: str) -> None:
    if not lookup:
        await ctx.send("Use: `!hotlist Customer Name sitevisit|notes|sent|followup|approved`")
        return

    matches = find_contacts(lookup)

    if not matches:
        await ctx.send(
            f"No Rolodex card found for **{lookup}**.\n"
            "I did not create a new customer card. Check the customer name and try again."
        )
        return
    elif len(matches) > 1:
        await send_long(ctx, format_match_list(matches))
        return
    else:
        contact = matches[0]

    stage = HOTLIST_STAGES[step]

    if step == "approved":
        burner = next_available_burner(contact["id"])
        if burner is None:
            await ctx.send(OVEN_FULL_REPLY)
            return

        add_note(
            contact,
            stage["journal"],
            created_by=str(ctx.author),
            note_type="hotlist_progress",
        )

        supabase.table("chisme_contacts").update({
            "hotlist_temperature": 100,
            "status": "active_project",
            "next_action": "Active project in oven",
            "pipeline_stage": stage["stage"],
            "last_outcome": stage["stage"],
            "updated_at": now_iso(),
        }).eq("id", contact["id"]).execute()

        set_active(
            contact,
            reason="Estimate approved. Active project created from Hot List.",
            burner_position=burner,
            owner="Daniel",
        )

        await ctx.send(
            f"🔥 **{contact.get('name')}** moved to the Oven.\n"
            f"Burner: {burner}\n"
            f"Stage: {stage['stage']}"
        )
        return

    add_note(
        contact,
        stage["journal"],
        created_by=str(ctx.author),
        note_type="hotlist_progress",
    )

    supabase.table("chisme_contacts").update({
        "hotlist_temperature": stage["temp"],
        "status": "lead",
        "next_action": stage["next_action"],
        "pipeline_stage": stage["stage"],
        "last_outcome": stage["stage"],
        "updated_at": now_iso(),
    }).eq("id", contact["id"]).execute()

    if step == "sitevisit":
        hotlist_note_sessions[ctx.author.id] = {
            "contact_id": contact["id"],
            "contact_name": contact.get("name"),
            "step": "sitevisit_notes",
        }

        await ctx.send(
            f"✅ Site visit completed for **{contact.get('name')}**.\n"
            f"🌡 60°\n"
            f"Next: Write estimate notes.\n\n"
            "What did you learn during the site visit?\n\n"
            "I’ll save anything useful for the estimate.\n\n"
            "Type `cancel` to pause this for later."
        )
        return

    await ctx.send(
        f"✅ **{contact.get('name')}** advanced.\n"
        f"🌡 {stage['temp']}°\n"
        f"Next: {stage['next_action']}\n"
        f"Stage: {stage['stage']}"
    )
    
LEAD_CAPTURE_DISCARDED = "Lead capture thrown away"
LEAD_CAPTURE_SAVE_FAILED = (
    "I couldn't save that to the Lead Inbox right now — your notes are still with me, "
    "type `done` to try again."
)
LEAD_CAPTURE_STILL_OPEN = (
    "I couldn't save your lead capture to the Lead Inbox, so I kept it open and changed nothing else. "
    "Type `done` to try saving it again, or `cancel` to throw it away."
)
UNLINKED_LEAD_REPLY = (
    "📇 This lead isn't linked to a customer card yet. Pick **2** to match or create one first, "
    "so the notes land on their card."
)


def cancel_reply(cleared: List[str]) -> str:
    if not cleared:
        return "👍 Nothing active to cancel."
    if LEAD_CAPTURE_DISCARDED in cleared:
        return "👍 Workflow cancelled.\n\n🗑️ Lead capture thrown away."
    return "👍 Workflow cancelled.\n\nNothing was deleted. You can pick it back up later."


class LeadCaptureNotClosed(Exception):
    """A lead capture could not be saved or deleted, so its session was kept."""


def capture_lock(session: Session):
    """The per-capture lock that serializes its saves (a nullcontext for a session built without one)."""
    return session.get("lock") or nullcontext()


def close_lead_capture(session: Session, discard: bool) -> bool:
    """End a lead capture: delete its inbox row when discarding, else leave it ready to process.

    Returns True when a saved capture was deleted. Raises when the save or delete fails, so the caller
    can keep the session instead of losing the notes.
    """
    with capture_lock(session):
        lead_id = session.get("lead_id")
        if discard:
            if lead_id:
                deleted = response_rows(
                    supabase.table("chisme_leads").delete().eq("id", lead_id).eq("status", "unprocessed").execute()
                )
                return bool(deleted)
            return False
        if any(n.strip() for n in session.get("notes", [])):
            if not save_lead_capture(session, session.get("captured_by") or "", done=True):
                raise RuntimeError("the capture was not saved")
    return False


async def clear_user_sessions(user_id: int, discard_lead_capture: bool = False) -> List[str]:
    """Drop every Chismebot flow for this user.

    A lead capture in progress stays in the Lead Inbox unless discard_lead_capture is set (an explicit cancel).
    When closing that capture fails, nothing is cleared and LeadCaptureNotClosed is raised so the caller
    stops: the notes stay in the session for a retry.
    """
    cleared = []

    lead_session = lead_sessions.get(user_id)
    if lead_session:
        try:
            discarded = await asyncio.to_thread(close_lead_capture, lead_session, discard_lead_capture)
        except Exception as exc:
            print(f"[chismebot] closing lead capture {lead_session.get('lead_id')} failed: {exc}")
            raise LeadCaptureNotClosed() from exc
        lead_sessions.pop(user_id, None)
        cleared.append(LEAD_CAPTURE_DISCARDED if discarded else "Lead capture")

    if lead_processing_sessions.pop(user_id, None):
        cleared.insert(0, "Lead processing")

    if chisme_sessions.pop(user_id, None):
        cleared.append("Chisme")

    if stovetop_sessions.pop(user_id, None):
        cleared.append("Stovetop")

    if hotlist_note_sessions.pop(user_id, None):
        cleared.append("Hot List notes")

    if cremove_sessions.pop(user_id, None):
        cleared.append("Stovetop removal")

    return cleared

async def clear_sessions_or_stop(ctx) -> bool:
    """Clear the author's flows before a new command; False (after telling them) when an open lead capture would be lost."""
    try:
        await clear_user_sessions(ctx.author.id)
    except LeadCaptureNotClosed:
        await ctx.send(LEAD_CAPTURE_STILL_OPEN)
        return False
    return True


CANCEL_WORDS = frozenset({"cancel", "stop", "nevermind", "never mind"})


def is_cancel_word(user_id: int, content: str) -> bool:
    """A bare cancel word that ends this user's open Chismebot flow.

    Nobody else's message counts (it may be meant for another bot), and a lead capture takes every
    line but `cancel` as a note, so a note that is just "stop" or "nevermind" is kept.
    """
    word = content.strip().lower()
    if user_id in lead_sessions:
        return word == "cancel"
    return word in CANCEL_WORDS and any(user_id in store for store, _ in SESSION_FLOWS)


# Session stores in the order the on_message listener checks them, with the noun used in failure replies.
SESSION_FLOWS: List[Tuple[Dict[int, Session], str]] = [
    (lead_processing_sessions, "lead"),
    (lead_sessions, "lead"),
    (chisme_sessions, "chisme"),
    (stovetop_sessions, "stovetop entry"),
    (hotlist_note_sessions, "hotlist note"),
    (cremove_sessions, "oven removal"),
]


def _copy_session(session: Session) -> Session:
    """Deep copy of a session that keeps its capture lock shared: a lock cannot be copied, and a restored
    session must serialise with any save still holding the original."""
    lock = session.get("lock")
    return copy.deepcopy(session, {id(lock): lock} if lock is not None else None)


def snapshot_user_sessions(user_id: int) -> List[Optional[Session]]:
    return [_copy_session(store[user_id]) if user_id in store else None for store, _ in SESSION_FLOWS]


def restore_user_sessions(user_id: int, snapshot: List[Optional[Session]]) -> None:
    for (store, _), saved in zip(SESSION_FLOWS, snapshot):
        if saved is None:
            store.pop(user_id, None)
        else:
            store[user_id] = saved


def chisme_flow_noun(snapshot: List[Optional[Session]]) -> Optional[str]:
    for (_, noun), saved in zip(SESSION_FLOWS, snapshot):
        if saved:
            return noun
    return None


# ------------------------------------------------------------
# Lead Inbox helpers
# ------------------------------------------------------------

def _utc_stamp(moment: datetime) -> str:
    """A UTC timestamp PostgREST accepts inside a filter (no '+' and no microseconds)."""
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def capture_is_open(lead: Row) -> bool:
    """True while a !lead capture, in any process, still holds this row (see CAPTURE_IDLE_SECONDS)."""
    until = lead.get("capture_open_until")
    return bool(until) and datetime.fromisoformat(until) > datetime.now(timezone.utc)


def get_unprocessed_leads(limit: int = 50) -> List[Row]:
    """The processing inbox, without captures somebody is still typing (in any process)."""
    now = _utc_stamp(datetime.now(timezone.utc))
    return response_rows(
        supabase.table("chisme_leads")
        .select("*")
        .eq("status", "unprocessed")
        .or_(f"capture_open_until.is.null,capture_open_until.lt.{now}")
        .order("captured_at", desc=False)
        .limit(limit)
        .execute()
    )


# Returns the row, or None if PostgREST returned none. No return annotation: callers dereference it unchecked,
# and that path is unreachable (see story #209).
def get_lead_by_id(lead_id: Any):
    rows = response_rows(
        supabase.table("chisme_leads")
        .select("*")
        .eq("id", lead_id)
        .limit(1)
        .execute()
    )
    return rows[0] if rows else None


def get_contact_by_id(contact_id: Any) -> Optional[Row]:
    rows = response_rows(supabase.table("chisme_contacts").select("*").eq("id", contact_id).limit(1).execute())
    return rows[0] if rows else None


def lead_copy_key(kind: str, *parts: str) -> str:
    """Key of one lead-note copy on a card, unique per (card, lead) in chisme_notes (bug #385)."""
    return f"{kind}:" + hashlib.sha256("\x1f".join(parts).encode()).hexdigest()


def copy_lead_note_to_card(contact: Row, lead_id: str, key: str, text: str, created_by: Optional[str]) -> None:
    """Put one lead note on the card once: a copy already stored under this lead and key is not added again.

    The key lives in the database, so a retry after a failed later write, or after a restart, finds the copy.
    The card refresh runs on every call, so a retry also finishes one that failed after the copy landed.
    """
    already = response_rows(
        supabase.table("chisme_notes").select("id")
        .eq("contact_id", contact["id"]).eq("source_lead_id", lead_id).eq("source_key", key).limit(1).execute()
    )
    if not already:
        journal = ensure_journal(contact["id"])
        if not journal:
            raise RuntimeError(f"could not open the journal of contact {contact['id']}")
        try:
            saved = insert_journal_note(journal, contact["id"], text, created_by, "lead", (lead_id, key))
        except APIError as exc:
            if exc.code != "23505":
                raise
            saved = True  # a concurrent caller stored this copy first (chisme_notes_lead_copy_key)
        if not saved:
            raise RuntimeError(f"could not copy the lead note to contact {contact['id']}")
    refresh_card_from_note(contact, text, "lead")


def link_lead_to_contact(lead: Row, contact: Row, created_by: Optional[str] = None) -> Row:
    """Set the lead's contact and put everything captured so far on that customer's card."""
    current = get_lead_by_id(lead["id"]) or lead
    if current.get("contact_id") == contact["id"]:
        # Already linked to this card, which already holds the copied notes: copying again would duplicate them.
        return current
    # Copy first and link second: a failed copy raises with the lead still unlinked, so the caller keeps
    # the matching step and a retry starts clean instead of finding a link that is missing its notes.
    raw = (current.get("raw_notes") or lead.get("raw_notes") or "").strip()
    if raw:
        text = f"Lead notes:\n{raw}"
        # A copy that landed but whose link write then failed is already on the card: it is not added again.
        copy_lead_note_to_card(contact, lead["id"], lead_copy_key("link", text), text,
                               created_by or lead.get("captured_by"))
    supabase.table("chisme_leads").update({"contact_id": contact["id"], "updated_at": now_iso()}).eq("id", lead["id"]).execute()
    return get_lead_by_id(lead["id"]) or lead


def save_lead_capture(session: Session, captured_by: str, done: bool = False) -> Optional[Row]:
    """Write a !lead capture to the Lead Inbox: insert the row on the first note, update it after that."""
    with capture_lock(session):
        return _save_lead_capture_locked(session, captured_by, done)


def _save_lead_capture_locked(session: Session, captured_by: str, done: bool) -> Optional[Row]:
    notes = [n.strip() for n in session.get("notes", []) if n.strip()]
    open_until = datetime.now(timezone.utc) + timedelta(seconds=CAPTURE_IDLE_SECONDS)
    payload = {
        "raw_notes": "\n".join(notes),
        "next_action": "Process lead" if done else "Capture in progress",
        "capture_open_until": None if done else _utc_stamp(open_until),
        "updated_at": now_iso(),
    }
    if session.get("lead_saved"):
        rows = response_rows(supabase.table("chisme_leads").update(payload).eq("id", session["lead_id"]).execute())
        if rows:
            return rows[0]
        session.pop("lead_saved", None)  # the row is gone: write it again under the same id
    # The id is chosen here, not by the database, so a retry after an insert whose answer was lost writes
    # the same row (upsert) instead of adding a second one.
    lead_id = session.setdefault("lead_id", str(uuid.uuid4()))
    rows = response_rows(
        supabase.table("chisme_leads")
        .upsert({
            **payload,
            "id": lead_id,
            "captured_at": session.get("started_at") or now_iso(),
            "captured_by": captured_by,
            "status": "unprocessed",
        })
        .execute()
    )
    if not rows:
        return None
    session["lead_saved"] = True
    return rows[0]


def append_lead_note(lead: Row, note: str, label: str = "Processing note") -> str:
    existing = (lead.get("raw_notes") or "").strip()
    stamp = datetime.now(ZoneInfo("America/Chicago")).strftime("%Y-%m-%d %H:%M")
    addition = f"[{stamp}] {label}: {note.strip()}"
    combined = f"{existing}\n\n{addition}".strip()
    supabase.table("chisme_leads").update({
        "raw_notes": combined,
        "updated_at": now_iso(),
    }).eq("id", lead["id"]).execute()
    return combined


def record_lead_note(lead: Row, note: str, label: str, created_by: Optional[str] = None) -> str:
    """Append to the lead's raw notes and, when the lead has a customer card, add the same note there."""
    contact = get_contact_by_id(lead["contact_id"]) if lead.get("contact_id") else None
    if contact:
        # The card goes first. The copy key includes the lead's notes as they are before this note is appended:
        # until the lead write lands they do not change, so a retry finds the copy already on the card; once it
        # lands they differ, so the same note sent again on purpose is added again.
        lead = get_lead_by_id(lead["id"]) or lead
        key = lead_copy_key("note", label, note.strip(), lead.get("raw_notes") or "")
        copy_lead_note_to_card(contact, lead["id"], key, f"{label}: {note.strip()}", created_by)
    return append_lead_note(lead, note, label)


async def link_lead_in_session(channel: Messageable, lead: Row, contact: Row, author: object) -> Optional[Row]:
    """Link a lead to a card from the Lead Inbox flow; None when the link or the note copy did not save.

    On None the lead is still unlinked, so the caller keeps the matching step and the user can retry.
    """
    try:
        return await asyncio.to_thread(link_lead_to_contact, lead, contact, str(author))
    except Exception as exc:
        print(f"[chismebot] linking lead {lead.get('id')} to contact {contact.get('id')} failed: {exc}")
    await channel.send("📇 I couldn't link this lead to that card right now. Pick **2** again in a minute.")
    return None


async def record_lead_note_in_session(channel: Messageable, lead: Row, note: str, label: str, author: object) -> bool:
    """Save a processing note; False (after telling the user) when it did not save, so the caller stays on its step."""
    try:
        await asyncio.to_thread(record_lead_note, lead, note, label, str(author))
    except Exception as exc:
        print(f"[chismebot] saving {label} note on lead {lead.get('id')} failed: {exc}")
        await channel.send("📝 Ojo: I couldn't save that note on the lead and its customer card. Send it again to retry.")
        return False
    return True


def close_lead_with_reason(lead_id: object, reason: str) -> None:
    supabase.table("chisme_leads").update({
        "status": "closed",
        "next_action": f"Closed: {reason}"[:500],
        "callback_date": None,
        "updated_at": now_iso(),
    }).eq("id", lead_id).execute()


def lead_preview(lead: Row, limit: int = 120) -> str:
    raw = (lead.get("raw_notes") or "").strip()
    if not raw:
        return "No notes"
    first = " ".join(raw.split())
    return first[:limit] + ("..." if len(first) > limit else "")


def try_link_lead_to_existing_contact(lead: Row) -> Row:
    """Auto-link an unlinked lead when its raw capture contains a unique phone/email match."""
    if not lead or lead.get("contact_id"):
        return lead

    raw = lead.get("raw_notes") or ""

    emails = set(re.findall(r"[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}", raw, flags=re.I))
    phone_candidates = set()
    for match in re.findall(r"(?:\+?1[\s.\-]?)?(?:\(?\d{3}\)?[\s.\-]?)\d{3}[\s.\-]?\d{4}", raw):
        digits = re.sub(r"\D", "", match)
        if len(digits) == 11 and digits.startswith("1"):
            digits = digits[1:]
        if len(digits) == 10:
            phone_candidates.add(digits)

    if not emails and not phone_candidates:
        return lead

    contacts = response_rows(
        supabase.table("chisme_contacts")
        .select("id,name,phone,email")
        .execute()
    )

    matches = []
    for contact in contacts:
        email = (contact.get("email") or "").strip().lower()
        phone = re.sub(r"\D", "", contact.get("phone") or "")
        if len(phone) == 11 and phone.startswith("1"):
            phone = phone[1:]

        email_match = email and email in {e.lower() for e in emails}
        phone_match = phone and phone in phone_candidates
        if email_match or phone_match:
            matches.append(contact)

    unique = {c["id"]: c for c in matches}
    if len(unique) != 1:
        return lead

    contact = next(iter(unique.values()))
    # The match query selects only a few columns; add_note needs the full card (summary included).
    contact_row = get_contact_by_id(contact["id"])
    return link_lead_to_contact(lead, contact_row or contact)


def sync_lead_callback_to_contact(lead: Row) -> Row:
    if not lead:
        return lead
    lead = try_link_lead_to_existing_contact(lead)
    if lead.get("callback_date") and lead.get("contact_id"):
        supabase.table("chisme_contacts").update({
            "next_followup_date": lead["callback_date"],
            "next_contact_date": lead["callback_date"],
        }).eq("id", lead["contact_id"]).execute()
    return lead


def lead_opportunity_name(lead: Optional[Row], label: str) -> str:
    if lead and lead.get("contact_id"):
        rows=response_rows(supabase.table("chisme_contacts").select("name").eq("id",lead["contact_id"]).limit(1).execute())
        if rows and rows[0].get("name"):
            return f"{rows[0]['name']} — {label}"[:160]
    return label[:160]


def promote_lead_to_opportunity(lead: Optional[Row], label: str = "Lead opportunity") -> Optional[Row]:
    with _promotion_lock:
        return _promote_lead_to_opportunity_locked(lead, label)


def _promote_lead_to_opportunity_locked(lead: Optional[Row], label: str) -> Optional[Row]:
    if not lead:
        return None
    lead=sync_lead_callback_to_contact(try_link_lead_to_existing_contact(lead))
    if not lead.get("contact_id"):
        return None
    existing=response_rows(supabase.table("chisme_opportunities").select("*").eq("lead_id",lead["id"]).limit(1).execute())
    payload={"contact_id":lead.get("contact_id"),"scope_notes":lead.get("raw_notes") or "","next_action":lead.get("next_action"),"callback_date":lead.get("callback_date"),"status":"open","updated_at":now_iso()}
    if existing:
        # By lead_id, not id: the row the lookup saw may be a duplicate the #383 migration is deleting.
        rows=response_rows(supabase.table("chisme_opportunities").update(payload).eq("lead_id",lead["id"]).execute())
    else:
        try:
            rows=response_rows(supabase.table("chisme_opportunities").insert({**payload,"lead_id":lead["id"],"opportunity_name":lead_opportunity_name(lead,label),"pipeline_stage":"New Opportunity","temperature":50}).execute())
        except APIError as exc:
            # Another writer promoted this lead after the lookup (unique lead_id, bug #383).
            if exc.code != "23505":
                raise
            rows=response_rows(supabase.table("chisme_opportunities").update(payload).eq("lead_id",lead["id"]).execute())
    if not rows:
        return None
    opp=rows[0]
    supabase.table("chisme_leads").update({"status":"processed","updated_at":now_iso()}).eq("id",lead["id"]).execute()
    return opp


def auto_promote_callback_leads() -> None:
    rows=response_rows(supabase.table("chisme_leads").select("*").eq("status","unprocessed").execute())
    for lead in rows:
        if lead.get("callback_date"):
            promote_lead_to_opportunity(lead,"Callback / follow-up")


def fresh_lead_menu_text(lead: Row) -> str:
    """The menu for the lead's current row; the fetch and the render both run in the worker thread."""
    return lead_menu_text(get_lead_by_id(lead["id"]))


def lead_menu_text(lead: Row, auto_link: bool = True) -> str:
    """The Process Lead menu. auto_link=False skips the phone/email match (and its writes), for a render after a failed link."""
    if auto_link:
        lead = try_link_lead_to_existing_contact(lead)
    callback = lead.get("callback_date")
    linked = lead.get("contact_id")
    customer_label = "Not linked"

    if linked:
        rows = response_rows(
            supabase.table("chisme_contacts")
            .select("name")
            .eq("id", linked)
            .limit(1)
            .execute()
        )
        customer_label = rows[0].get("name") if rows else "Linked"

    return (
        f"📥 **PROCESS LEAD**\n\n"
        f"{lead.get('raw_notes') or '(no notes)'}\n\n"
        f"**Current next action:** {lead.get('next_action') or 'Not set'}\n"
        f"**Callback:** {callback or 'None'}\n"
        f"**Customer card:** {customer_label}\n\n"
        "**What do you want to do?**\n"
        "1. 📞 Contact customer / log outcome\n"
        "2. 📇 Create or match customer card\n"
        "3. 📅 Record scheduling / estimate plan\n"
        "4. 🔎 Research something\n"
        "5. 🤝 Ask colleague / subcontractor\n"
        "6. ⏳ Waiting / set callback\n"
        "7. 📝 Add note\n"
        "8. 🧹 Close / remove lead\n"
        "0. ↩️ Back to Lead Inbox"
    )

# ------------------------------------------------------------
# Discord command registration
# ------------------------------------------------------------

def register_chisme(bot: commands.Bot) -> None:

    @bot.command(name="chismebot")
    async def chismebot_help(ctx):
        await ctx.send(
            "💬 **CHISMEBOT**\n\n"

            "📥 **Lead Inbox**\n"
            "`!lead` (or `!lead first note`)\n"
            "Start capturing a new lead. Keep sending notes, then type `done` (or `cancel`).\n\n"
            "`!leads`\n"
            "Work through the unprocessed leads in the inbox.\n\n"

            "📓 **Chisme Log**\n"
            "`!chisme Name`\n"
            "Open that customer’s workspace: recent chisme, callbacks, temperature, and Fridge/Stovetop/Oven moves.\n\n"
            "`!chisme Name | note`\n"
            "Add a note to that customer’s journal.\n\n"

            "📇 **Rolodex**\n"
            "`!cshow Name`\n"
            "Show customer contact info, summary, and recent chisme.\n\n"
            "`!cset Name | phone: 210... | address: ... | email: ...`\n"
            "Update customer contact info.\n\n"

            "🍲 **Stovetop / Warm Opportunities**\n"
            "`!stovetop` (or `!hotlist`)\n"
            "Show customers moving toward an estimate or project.\n\n"
            "`!stovetop Name`\n"
            "Show one customer’s stage, next action, and recent activity.\n\n"
            "`!stovetop Name sitevisit|notes|sent|followup|approved`\n"
            "Move the customer forward. `sitevisit` asks for your site-visit notes; "
            "`notes` just marks the estimate notes as written.\n\n"

            "🔥 **Oven / Active Projects**\n"
            "`!oven`\n"
            "Show active projects.\n\n"
            "`!cactive Name | burner: 1 | reason: project needs attention` (or `!stove`)\n"
            "Manually put a customer in the Oven.\n\n"
            "`!cremove Name`\n"
            "Take a project out of the Oven with follow-up notes.\n\n"

            "🛑 `!cancel` (or `!stop`)\n"
            "Drop whatever Chismebot flow you have open. Inside a flow, a plain `cancel` works too."
        )

    @bot.command(name="leads")
    async def leads(ctx):
        if not await clear_sessions_or_stop(ctx):
            return
        await asyncio.to_thread(auto_promote_callback_leads)
        rows = get_unprocessed_leads()
        if not rows:
            await ctx.send("📥 **Lead Inbox is clear.** No unprocessed leads.")
            return
        lead_processing_sessions[ctx.author.id] = {"step": "select_lead", "leads": rows}
        lines = [f"📥 **LEAD INBOX — {len(rows)} unprocessed**", ""]
        for i, lead in enumerate(rows, 1):
            lines.append(f"**{i}.** {lead_preview(lead)}\n   Next: {lead.get('next_action') or 'Process lead'}")
        lines.extend(["", "Which lead do you want to work on?", "Reply with a number, or `cancel`."])
        await send_long(ctx, "\n".join(lines))

    @bot.command(name="lead")
    async def lead(ctx, *, raw=""):
        if not await clear_sessions_or_stop(ctx):
            return
        notes = [raw.strip()] if raw.strip() else []
        session: Session = {"notes": notes, "started_at": now_iso(), "captured_by": str(ctx.author), "lock": threading.RLock()}
        lead_sessions[ctx.author.id] = session

        if notes:
            try:
                saved = await asyncio.to_thread(save_lead_capture, session, str(ctx.author))
            except Exception as exc:
                print(f"[chismebot] saving lead capture failed: {exc}")
                saved = None
            await ctx.send(
                "📥 **Lead capture started.**\n"
                "First note captured. Keep sending anything else you learn.\n"
                "Every note is saved to the Lead Inbox as you send it.\n\n"
                "Type `done` when you're finished or `cancel` to throw it away."
            )
            if not saved:
                await ctx.send(LEAD_CAPTURE_SAVE_FAILED)
        else:
            await ctx.send(
                "📥 **Lead capture started.**\n"
                "Send me whatever you know — job notes, name, phone, source, event, "
                "or even just what you need to remember.\n"
                "Every note is saved to the Lead Inbox as you send it.\n\n"
                "Keep sending messages. Type `done` when you're finished or `cancel` to throw it away."
            )

    @bot.command(name="chisme")
    async def chisme(ctx, *, raw=""):
        if not raw.strip():
            await ctx.send("Use: `!chisme Name` or `!chisme Name | note`")
            return

        lookup, note = split_lookup_note(raw)
        matches = find_contacts(lookup)

        if not matches:
            if note is None:
                await ctx.send(
                    f"No Rolodex card found for **{lookup}**.\n"
                    f"To create one, use: `!chisme {lookup} | <note>`"
                )
                return
            contact = create_contact_stub(lookup, note)
        elif len(matches) > 1:
            await send_long(ctx, format_match_list(matches))
            return
        else:
            contact = matches[0]

        if note is None:
            # Chisme is the general-purpose customer workspace, regardless of
            # whether the customer is in the Fridge, on the Stovetop, or in the Oven.
            if not await clear_sessions_or_stop(ctx):
                return

            journal, notes = get_journal(contact["id"])
            real_notes = [
                n for n in notes
                if n.get("note_type") != "journal_anchor"
                and (n.get("note_text") or "").strip()
            ]

            chisme_sessions[ctx.author.id] = {
                "step": "customer_menu",
                "contact_id": contact["id"],
                "contact_name": contact.get("name") or "Unknown",
            }

            callback = contact.get("next_followup_date") or contact.get("next_contact_date")
            temp = int(contact.get("hotlist_temperature") or 0)
            location = "Oven" if temp >= 100 else ("Stovetop" if temp >= 51 else "Fridge")

            lines = [
                f"📓 **{contact.get('name')}**",
                f"📍 {location} · 🌡 {temp}°",
                f"Stage: {contact.get('pipeline_stage') or 'Stage not set'}",
                f"Next: {contact.get('next_action') or 'No next action set'}",
                f"📅 Callback: {callback or 'None scheduled'}",
                "",
                "**Recent chisme**",
            ]

            if not real_notes:
                lines.append("No chisme notes yet.")
            else:
                for n in real_notes[:5]:
                    lines.append(f"• {n.get('note_date')}: {short(n.get('note_text'), 220)}")

            lines.extend([
                "",
                "**What do you want to do?**",
                "1. 📝 Add chisme",
                "2. 📅 Set / change callback",
                "3. 🌡 Change temperature",
                "4. 🍲 Move to Stovetop",
                "5. 🧊 Move to Fridge",
                "6. 🔥 Move to Oven",
                "7. ✅ Done",
            ])

            await send_long(ctx, "\n".join(lines))
            return

        add_note(contact, note, created_by=str(ctx.author), note_type="chisme")

        await ctx.send(
            f"✅ Chisme saved for **{contact.get('name')}**.\n"
            f"Use `!stovetop {contact.get('name')}` to see their customer workflow."
        )

    @bot.command(name="cset")
    async def cset(ctx, *, raw=""):
        lookup, updates = parse_fields(raw)

        if not lookup:
            await ctx.send("Use: `!cset Name | phone: ... | address: ... | email: ...`")
            return

        if set(updates) <= {"updated_at"}:
            await ctx.send("No update fields found.")
            return

        matches = find_contacts(lookup)

        if len(matches) > 1:
            await send_long(ctx, format_match_list(matches))
            return

        contact = matches[0] if matches else create_contact_stub(lookup, raw)

        supabase.table("chisme_contacts").update(updates).eq("id", contact["id"]).execute()
        ensure_journal(contact["id"])
        add_note(contact, f"Rolodex updated: {raw}", created_by=str(ctx.author), note_type="rolodex_update")

        await ctx.send(f"✅ Rolodex updated for **{updates.get('name') or contact.get('name')}**")

    @bot.command(name="cactive", aliases=["stove"])
    async def cactive(ctx, *, raw=""):
        if not raw.strip():
            await ctx.send("Use: `!cactive Name | burner: 1 | reason: project needs attention`")
            return

        parts = [p.strip() for p in raw.split("|") if p.strip()]
        lookup = parts[0]
        burner = None
        reason = "Project in oven"

        for p in parts[1:]:
            lower = p.lower()
            if lower.startswith("burner"):
                m = re.search(r"([1-4])", lower)
                if m:
                    burner = int(m.group(1))
            elif lower.startswith("reason"):
                reason = p.split(":", 1)[1].strip() if ":" in p else p
            else:
                reason = p

        matches = find_contacts(lookup)

        if len(matches) > 1:
            await send_long(ctx, format_match_list(matches))
            return

        contact_id = matches[0]["id"] if matches else None
        if burner is None:
            burner = next_available_burner(contact_id)
            if burner is None:
                await ctx.send(OVEN_FULL_REPLY)
                return
        else:
            holder = burner_holder(burner, contact_id)
            if holder:
                holder_name = (holder.get("chisme_contacts") or {}).get("name") or "another customer"
                await ctx.send(
                    f"🔥 Burner {burner} is taken by **{holder_name}**.\n"
                    "Pick another burner, or leave it out and I'll use a free one."
                )
                return

        contact = matches[0] if matches else create_contact_stub(lookup, reason)
        supabase.table("chisme_contacts").update({
            "hotlist_temperature": 100,
            "status": "active_project",
            "pipeline_stage": "Active Project",
            "next_action": "Active project in oven",
            "last_outcome": "Moved to Oven",
            "updated_at": now_iso(),
        }).eq("id", contact["id"]).execute()
        set_active(contact, reason=reason, burner_position=burner)
        ensure_journal(contact["id"])

        await ctx.send(f"✅ Oven: **{contact.get('name')}** on burner {burner} — {reason}")

    @bot.command(name="clist", aliases=["oven"])
    async def clist(ctx):
        rows = get_active()
        if not rows:
            await ctx.send("No projects in the oven right now.")
            return

        lines = ["🔥 **Oven / Active Projects**\n"]

        for row in rows:
            c = row.get("chisme_contacts") or {}
            lines.append(
                f"Burner {row.get('burner_position')}: **{c.get('name')}**\n"
                f"  Reason: {row.get('active_reason') or 'none'}\n"
                f"  Phone: {c.get('phone') or 'not saved'}\n"
            )

        await send_long(ctx, "\n".join(lines))

    @bot.command(name="cshow")
    async def cshow(ctx, *, lookup=""):
        matches = find_contacts(lookup)

        if not matches:
            await ctx.send(f"No Rolodex card found for **{lookup}**.")
            return

        if len(matches) > 1:
            await send_long(ctx, format_match_list(matches))
            return

        c = matches[0]
        journal, notes = get_journal(c["id"])

        active = response_rows(
            supabase.table("chisme_active")
            .select("*")
            .eq("contact_id", c["id"])
            .limit(1)
            .execute()
        )

        lines = [
            f"📇 **{c.get('name')}**",
            f"Phone: {c.get('phone') or 'not saved'}",
            f"Email: {c.get('email') or 'not saved'}",
            f"Address: {c.get('address') or 'not saved'}",
            f"Source: {c.get('source') or 'not saved'}",
            f"Stovetop: {c.get('hotlist_temperature') or 50}° — {c.get('pipeline_stage') or 'New Lead'}",
            f"Next Action: {c.get('next_action') or 'Contact customer / schedule site visit'}",
            f"Status: {c.get('status') or 'unknown'}",
            f"Summary: {c.get('chisme_summary') or 'none'}",
            "",
        ]

        if active:
            a = active[0]
            lines.extend([
                f"🔥 Oven slot: {a.get('burner_position')}",
                f"Reason: {a.get('active_reason')}",
                "",
            ])

        lines.append("Recent chisme:")
        real_notes = [
            n for n in notes
            if n.get("note_type") != "journal_anchor"
            and (n.get("note_text") or "").strip()
        ]
        if not real_notes:
            lines.append("No chisme notes yet.")
        else:
            for n in real_notes[:8]:
                lines.append(f"- {n.get('note_date')}: {short(n.get('note_text'), 220)}")

        await send_long(ctx, "\n".join(lines))

    @bot.command(name="hotlist", aliases=["stovetop"])
    async def hotlist(ctx, *, raw=""):
        raw = (raw or "").strip()

        if not raw:
            active_rows = response_rows(
                supabase.table("chisme_active")
                .select("contact_id")
                .execute()
            )
            active_ids = {r["contact_id"] for r in active_rows}

            rows = response_rows(
                supabase.table("chisme_contacts")
                .select("*")
                .gte("hotlist_temperature", 51)
                .lt("hotlist_temperature", 100)
                .order("hotlist_temperature", desc=True)
                .execute()
            )

            rows = [c for c in rows if c["id"] not in active_ids][:15]

            if not rows:
                await ctx.send("No warm customers on the Stovetop right now.")
                return

            stovetop_sessions[ctx.author.id] = {
                "step": "select_customer",
                "customers": rows,
            }

            lines = ["🍲 **STOVETOP / WARM OPPORTUNITIES**", ""]

            for i, c in enumerate(rows, 1):
                temp = c.get("hotlist_temperature") or 51
                name = c.get("name") or "Unknown"
                stage = c.get("pipeline_stage") or "Stage not set"
                next_action = c.get("next_action") or "No next action set"

                lines.append(
                    f"**{i}. {name} — {temp}° — {stage}**\n"
                    f"   Next: {next_action}"
                )

            lines.extend([
                "",
                "**Which customer do you want to work with?**",
                "Reply with a number, or `cancel`."
            ])

            await send_long(ctx, "\n".join(lines))
            return

        parts = raw.split()
        possible_step = parts[-1].lower()

        if possible_step in HOTLIST_STAGES:
            lookup = " ".join(parts[:-1]).strip()
            await advance_hotlist_customer(ctx, lookup, possible_step)
            return

        lookup = raw
        matches = find_contacts(lookup)

        if not matches:
            await ctx.send(f"No Rolodex card found for **{lookup}**.")
            return

        if len(matches) > 1:
            await send_long(ctx, format_match_list(matches))
            return

        c = matches[0]
        # Read-only: looking at a card must not change it (bug #53).
        journal, notes = get_journal(c["id"], create=False)

        temp = c.get("hotlist_temperature") or 50
        next_action = c.get("next_action") or "Contact customer / schedule site visit"
        stage = c.get("pipeline_stage") or "New Lead"

        lines = [
            f"**{c.get('name')}**",
            "",
            f"🌡 **{temp}°**",
            "",
            temp_bar(temp),
            "",
            "**Current Stage**",
            stage,
            "",
            "**Next Action**",
            next_action,
            "",
            "**Recent Activity**",
        ]

        real_notes = [
            n for n in notes
            if n.get("note_type") in {"hotlist_progress", "site_visit_notes", "estimate_notes", "chisme"}
            and (n.get("note_text") or "").strip()
        ]

        if not real_notes:
            lines.append("No recent activity yet.")
        else:
            for n in real_notes[:5]:
                lines.append(f"• {short(n.get('note_text'), 180)}")

        await send_long(ctx, "\n".join(lines))

    @bot.command(name="cremove")
    async def cremove(ctx, *, lookup=""):
        if not lookup.strip():
            await ctx.send("Use: `!cremove Name`")
            return

        matches = find_contacts(lookup)

        if len(matches) > 1:
            await send_long(ctx, format_match_list(matches))
            return

        if not matches:
            await ctx.send(f"No Rolodex card found for **{lookup}**.")
            return

        contact = matches[0]

        in_oven = response_rows(
            supabase.table("chisme_active")
            .select("id")
            .eq("contact_id", contact["id"])
            .limit(1)
            .execute()
        )
        if not in_oven:
            # Drop an earlier !cremove still waiting for a reason, so the next reply cannot apply to it.
            cremove_sessions.pop(ctx.author.id, None)
            await ctx.send(f"**{contact.get('name')}** is not in the Oven. Nothing to take out.")
            return

        cremove_sessions[ctx.author.id] = {
            "contact": contact,
            "step": "reason",
        }

        await ctx.send(
            f"Why are we taking **{contact.get('name')}** out of the oven?\n\n"
            "1. Not ready / needs to reschedule\n"
            "2. Not responding\n"
            "3. Chose someone else\n"
            "4. Changed mind\n"
            "5. Job completed\n"
            "6. Other"
        )

    @bot.command(name="cancel", aliases=["stop"])
    async def cancel_workflow(ctx):
        try:
            cleared = await clear_user_sessions(ctx.author.id, discard_lead_capture=True)
        except LeadCaptureNotClosed:
            await ctx.send(LEAD_CAPTURE_STILL_OPEN)
            return
        await ctx.send(cancel_reply(cleared))

    @bot.listen("on_message")
    async def handle_cremove_session(message):
        if message.author.bot:
            return
        snapshot = snapshot_user_sessions(message.author.id)
        try:
            await _chisme_session_step(message)
        except Exception as exc:
            # A failed Discord reply or menu refresh happens after the step saved and advanced the session;
            # rolling back then would let a resend append the same note twice.
            if not is_delivery_error(exc):
                restore_user_sessions(message.author.id, snapshot)
            ref = new_ref()
            log_failure(
                ref, "chismebot session listener", message.author, message.author.id,
                message.channel, exc, kind="LISTENER ERROR",
            )
            noun = chisme_flow_noun(snapshot)
            if noun:
                await safe_send(message.channel, listener_failure_reply("chisme", ref, noun), ref)

    async def _chisme_session_step(message):
        if message.author.bot:
            return
    
        # `!cancel` and `!stop` belong to the cancel command, so the listener stays out of every `!` message.
        if message.content.startswith("!"):
            return

        if is_cancel_word(message.author.id, message.content):
            try:
                cleared = await clear_user_sessions(message.author.id, discard_lead_capture=True)
            except LeadCaptureNotClosed:
                await message.channel.send(LEAD_CAPTURE_STILL_OPEN)
                return
            await message.channel.send(cancel_reply(cleared))
            return

        # Interactive Lead Inbox / processing workflow
        processing_session = lead_processing_sessions.get(message.author.id)
        if processing_session:
            content = message.content.strip()
            step = processing_session.get("step")

            if step == "select_lead":
                if not content.isdigit():
                    await message.channel.send("Reply with a lead number, or `cancel`.")
                    return
                index = int(content) - 1
                leads_list = processing_session.get("leads") or []
                if index < 0 or index >= len(leads_list):
                    await message.channel.send("That number isn't in the Lead Inbox. Try again.")
                    return
                lead = get_lead_by_id(leads_list[index]["id"])
                if not lead or lead.get("status") != "unprocessed":
                    lead_processing_sessions.pop(message.author.id, None)
                    await message.channel.send("That lead is no longer unprocessed. Run `!leads` to refresh the inbox.")
                    return
                if capture_is_open(lead):
                    lead_processing_sessions.pop(message.author.id, None)
                    await message.channel.send(
                        "✍️ That lead is still being captured — somebody is typing notes into it right now. "
                        "Run `!leads` again once they type `done`."
                    )
                    return
                # An idle capture of this lead returned to the inbox; its session must not write over the lead
                # once somebody is processing it.
                for uid in [u for u, s_ in lead_sessions.items() if s_.get("lead_id") == lead["id"]]:
                    lead_sessions.pop(uid, None)
                processing_session["lead_id"] = lead["id"]
                processing_session["step"] = "lead_menu"
                await send_long(message.channel, await asyncio.to_thread(lead_menu_text, lead))
                return

            lead = get_lead_by_id(processing_session.get("lead_id"))
            if not lead:
                lead_processing_sessions.pop(message.author.id, None)
                await message.channel.send("I lost that lead. Run `!leads` and try again.")
                return

            if step == "lead_menu":
                if content in {"1", "3", "4", "5", "6"}:
                    lead = await asyncio.to_thread(try_link_lead_to_existing_contact, lead)
                    if not lead.get("contact_id"):
                        await message.channel.send(UNLINKED_LEAD_REPLY)
                        return
                if content == "1":
                    processing_session["step"] = "contact_outcome"
                    await message.channel.send("📞 What happened when you contacted them? Tell me the outcome and what needs to happen next.")
                    return
                if content == "2":
                    processing_session["step"] = "customer_lookup"
                    await message.channel.send("📇 Type a customer name or phone number to search the Rolodex, or type `new` to create a customer card.")
                    return
                if content == "3":
                    processing_session["step"] = "schedule_note"
                    await message.channel.send("📅 What was scheduled, or what needs to be scheduled?")
                    return
                if content == "4":
                    processing_session["step"] = "research_task"
                    await message.channel.send("🔎 What do you need to research for this lead?")
                    return
                if content == "5":
                    processing_session["step"] = "network_task"
                    await message.channel.send("🤝 Who do you need to ask, and what do you need from them?")
                    return
                if content == "6":
                    processing_session["step"] = "waiting_note"
                    await message.channel.send("⏳ What are you waiting on? Include a callback date if you know it.")
                    return
                if content == "7":
                    processing_session["step"] = "add_lead_note"
                    await message.channel.send("📝 Add the note:")
                    return
                if content == "8":
                    processing_session["step"] = "close_reason"
                    await message.channel.send("🧹 Why are we removing this from the Lead Inbox?\n\n1. Not responding / went cold\n2. Customer no longer interested\n3. Not a fit for Handley Man\n4. Duplicate\n5. Already handled elsewhere\n6. Other")
                    return
                if content == "0":
                    rows = get_unprocessed_leads()
                    processing_session.clear(); processing_session.update({"step":"select_lead","leads":rows})
                    if not rows:
                        lead_processing_sessions.pop(message.author.id, None)
                        await message.channel.send("📥 Lead Inbox is clear.")
                        return
                    lines=[f"📥 **LEAD INBOX — {len(rows)} unprocessed**",""]
                    for i,item in enumerate(rows,1):
                        lines.append(f"**{i}.** {lead_preview(item)}\n   Next: {item.get('next_action') or 'Process lead'}")
                    lines.extend(["","Reply with a number, or `cancel`."])
                    await send_long(message.channel,"\n".join(lines)); return
                await message.channel.send("Reply with 1–8, or 0 to go back.")
                return

            if step == "contact_outcome":
                if not await record_lead_note_in_session(message.channel, lead, content, "Contact outcome", message.author):
                    return

                # Contacting the lead completes intake. Keep the history, but
                # remove it from the active Lead Inbox. Do not create an
                # opportunity unless later activity actually turns into one.
                supabase.table("chisme_leads").update({
                    "status": "closed",
                    "next_action": f"Handled: {content}"[:500],
                    "updated_at": now_iso(),
                }).eq("id", lead["id"]).execute()

                lead_processing_sessions.pop(message.author.id, None)

                await message.channel.send(
                    "✅ **Lead handled and removed from the Lead Inbox.**\n"
                    f"Contact outcome: {content}\n\n"
                    "The lead history is still saved."
                )
                return

            if step == "customer_lookup":
                if content.lower() == "new":
                    processing_session["step"] = "new_customer"
                    await message.channel.send("📇 Enter: `Name | phone: 210... | email: ... | address: ...`\nOnly include what you know.")
                    return
                matches = find_contacts(content)
                if not matches:
                    processing_session["step"] = "customer_lookup_no_match"
                    await message.channel.send(f"No Rolodex card found for **{content}**.\n\n1. Create new customer\n2. Search again\n3. Go back")
                    return
                if len(matches) == 1:
                    contact=matches[0]
                    linked = await link_lead_in_session(message.channel, lead, contact, message.author)
                    processing_session["step"]="lead_menu"
                    if linked is None:
                        await send_long(message.channel,await asyncio.to_thread(lead_menu_text, lead, False)); return
                    lead = linked
                    append_lead_note(lead,f"Linked to Rolodex customer: {contact.get('name')}","Customer")
                    await message.channel.send(f"📇 Lead linked to **{contact.get('name')}**.")
                    await send_long(message.channel,await asyncio.to_thread(fresh_lead_menu_text, lead))
                    return
                processing_session["step"]="customer_choose"; processing_session["customer_matches"]=matches
                lines=["I found multiple possible customer cards:",""]
                for i,c in enumerate(matches,1): lines.append(f"{i}. **{c.get('name')}** — {c.get('phone') or 'no phone'} — {c.get('address') or 'no address'}")
                lines.append("\nReply with the customer number, or `0` to search again.")
                await send_long(message.channel,"\n".join(lines)); return

            if step == "customer_lookup_no_match":
                if content == "1":
                    processing_session["step"]="new_customer"; await message.channel.send("📇 Enter: `Name | phone: 210... | email: ... | address: ...`"); return
                if content == "2":
                    processing_session["step"]="customer_lookup"; await message.channel.send("Type a customer name or phone number:"); return
                if content == "3":
                    processing_session["step"]="lead_menu"; await send_long(message.channel,await asyncio.to_thread(lead_menu_text, lead)); return
                await message.channel.send("Reply with 1, 2, or 3."); return

            if step == "customer_choose":
                if content == "0":
                    processing_session["step"]="customer_lookup"; await message.channel.send("Type a customer name or phone number:"); return
                if not content.isdigit(): await message.channel.send("Reply with a customer number, or 0 to search again."); return
                matches=processing_session.get("customer_matches") or []; index=int(content)-1
                if index<0 or index>=len(matches): await message.channel.send("That customer number isn't in the list."); return
                contact=matches[index]
                linked = await link_lead_in_session(message.channel, lead, contact, message.author)
                if linked is None:
                    processing_session["step"]="lead_menu"; processing_session.pop("customer_matches",None)
                    await send_long(message.channel,await asyncio.to_thread(lead_menu_text, lead, False)); return
                lead = linked
                sync_lead_callback_to_contact(lead)
                append_lead_note(lead,f"Linked to Rolodex customer: {contact.get('name')}","Customer")
                processing_session["step"]="lead_menu"; processing_session.pop("customer_matches",None)
                await message.channel.send(f"📇 Lead linked to **{contact.get('name')}**.")
                await send_long(message.channel,await asyncio.to_thread(fresh_lead_menu_text, lead))
                return

            if step == "new_customer":
                lookup, updates = parse_fields(content)
                if not lookup:
                    await message.channel.send("Give me at least a customer name or phone number."); return
                matches=find_contacts(lookup)
                if len(matches)==1:
                    contact=matches[0]
                elif len(matches)>1:
                    processing_session["step"]="customer_choose"; processing_session["customer_matches"]=matches
                    lines=["I found existing possible matches instead of creating a duplicate:",""]
                    for i,c in enumerate(matches,1): lines.append(f"{i}. **{c.get('name')}** — {c.get('phone') or 'no phone'} — {c.get('address') or 'no address'}")
                    lines.append("\nReply with the customer number, or `0` to search again.")
                    await send_long(message.channel,"\n".join(lines)); return
                else:
                    contact=create_contact_stub(lookup,lead.get("raw_notes") or "")
                    if not contact: await message.channel.send("I couldn't create the customer card."); return
                if updates:
                    supabase.table("chisme_contacts").update(updates).eq("id",contact["id"]).execute()
                    refreshed=response_rows(supabase.table("chisme_contacts").select("*").eq("id",contact["id"]).limit(1).execute())
                    if refreshed: contact=refreshed[0]
                linked = await link_lead_in_session(message.channel, lead, contact, message.author)
                if linked is None:
                    processing_session["step"]="lead_menu"
                    await send_long(message.channel,await asyncio.to_thread(lead_menu_text, lead, False)); return
                lead = linked
                sync_lead_callback_to_contact(lead)
                append_lead_note(lead,f"Linked to Rolodex customer: {contact.get('name')}","Customer")
                processing_session["step"]="lead_menu"
                await message.channel.send(f"📇 Customer card linked: **{contact.get('name')}**.")
                await send_long(message.channel,await asyncio.to_thread(fresh_lead_menu_text, lead))
                return

            if step == "schedule_note":
                if not await record_lead_note_in_session(message.channel, lead, content, "Scheduling", message.author):
                    return
                supabase.table("chisme_leads").update({"next_action":content[:500],"updated_at":now_iso()}).eq("id",lead["id"]).execute()
                opportunity=promote_lead_to_opportunity(get_lead_by_id(lead["id"]),"Scheduling / estimate")
                lead_processing_sessions.pop(message.author.id,None)
                await message.channel.send("📅 Scheduling plan saved. ✅ Lead moved out of intake and into Opportunities." if opportunity else "📅 Scheduling plan saved, but opportunity creation failed, so the lead stayed in intake.")
                return

            if step == "research_task":
                if not await record_lead_note_in_session(message.channel, lead, content, "Research", message.author):
                    return
                supabase.table("chisme_leads").update({"next_action":f"Research: {content}"[:500],"updated_at":now_iso()}).eq("id",lead["id"]).execute()
                opportunity=promote_lead_to_opportunity(get_lead_by_id(lead["id"]),"Research follow-up")
                lead_processing_sessions.pop(message.author.id,None)
                await message.channel.send("🔎 Research task saved. ✅ Lead moved out of intake and into Opportunities." if opportunity else "🔎 Research task saved, but opportunity creation failed, so the lead stayed in intake.")
                return

            if step == "network_task":
                if not await record_lead_note_in_session(message.channel, lead, content, "Network / subcontractor", message.author):
                    return
                supabase.table("chisme_leads").update({"next_action":f"Follow up with network: {content}"[:500],"updated_at":now_iso()}).eq("id",lead["id"]).execute()
                opportunity=promote_lead_to_opportunity(get_lead_by_id(lead["id"]),"Network / subcontractor follow-up")
                lead_processing_sessions.pop(message.author.id,None)
                await message.channel.send("🤝 Network/subcontractor action saved. ✅ Lead moved out of intake and into Opportunities." if opportunity else "🤝 Action saved, but opportunity creation failed, so the lead stayed in intake.")
                return

            if step == "waiting_note":
                lead=await asyncio.to_thread(try_link_lead_to_existing_contact, lead)
                callback=parse_followup_response(content)
                if not await record_lead_note_in_session(message.channel, lead, content, "Waiting", message.author):
                    return
                payload={"next_action":f"Waiting: {content}"[:500],"updated_at":now_iso()}
                if callback:
                    payload["callback_date"]=callback
                supabase.table("chisme_leads").update(payload).eq("id",lead["id"]).execute()
                lead=get_lead_by_id(lead["id"])
                sync_lead_callback_to_contact(lead)
                opportunity=promote_lead_to_opportunity(lead,"Callback / follow-up")
                lead_processing_sessions.pop(message.author.id,None)
                if opportunity:
                    if callback and lead.get("contact_id"):
                        await message.channel.send(f"⏳ Callback saved for {callback}.\n📇 It is in the normal Chisme customer callback fields too.\n✅ Lead moved out of intake and into Opportunities.")
                    elif callback:
                        await message.channel.send(f"⏳ Callback saved for {callback}.\n✅ Lead moved out of intake and into Opportunities.")
                    else:
                        await message.channel.send("⏳ Waiting action saved. ✅ Lead moved out of intake and into Opportunities.")
                else:
                    await message.channel.send("⏳ Waiting action saved, but opportunity creation failed, so the lead stayed in intake.")
                return

            if step == "add_lead_note":
                if not await record_lead_note_in_session(message.channel, lead, content, "Processing note", message.author):
                    return
                processing_session["step"]="lead_menu"
                await message.channel.send("📝 Note added."); await send_long(message.channel,await asyncio.to_thread(fresh_lead_menu_text, lead)); return

            if step in ("close_reason", "close_custom_reason"):
                if step == "close_reason":
                    reason_map={"1":"Not responding / went cold","2":"Customer no longer interested","3":"Not a fit for Handley Man","4":"Duplicate","5":"Already handled elsewhere"}
                    if content == "6": processing_session["step"]="close_custom_reason"; await message.channel.send("What is the reason?"); return
                    reason=reason_map.get(content)
                    if not reason: await message.channel.send("Reply with 1, 2, 3, 4, 5, or 6."); return
                else:
                    reason=content.strip()[:500] or "Other"
                # A resend after the close itself failed must not write the reason to the lead and card again, so the
                # close failure is handled here: the listener guard would roll the session back and drop the marker.
                if processing_session.get("close_note_saved") != reason:
                    if not await record_lead_note_in_session(message.channel, lead, reason, "Lead closed", message.author):
                        return
                    processing_session["close_note_saved"] = reason
                try:
                    await asyncio.to_thread(close_lead_with_reason, lead["id"], reason)
                except Exception as exc:
                    print(f"[chismebot] closing lead {lead.get('id')} failed: {exc}")
                    await message.channel.send("🧹 Ojo: the reason is saved, but the lead is still in the inbox. Send the same reason again to retry.")
                    return
                lead_processing_sessions.pop(message.author.id,None)
                await message.channel.send(f"🧹 Lead removed from the inbox.\nReason: **{reason}**"); return

        # Lead capture scratchpad
        lead_session = lead_sessions.get(message.author.id)
        if lead_session:
            content = message.content.strip()

            if content.lower() == "done":
                notes = [n.strip() for n in lead_session.get("notes", []) if n.strip()]
                if not notes:
                    lead_sessions.pop(message.author.id, None)
                    await message.channel.send(
                        "📥 Lead capture closed. Nothing was saved because there were no notes."
                    )
                    return

                try:
                    saved = await asyncio.to_thread(save_lead_capture, lead_session, str(message.author), True)
                except Exception as exc:
                    print(f"[chismebot] saving lead capture failed: {exc}")
                    saved = None

                if not saved:
                    await message.channel.send(LEAD_CAPTURE_SAVE_FAILED)
                    return

                lead_sessions.pop(message.author.id, None)
                await message.channel.send(
                    f"📥 **Lead saved.**\n"
                    f"{len(notes)} note{'s' if len(notes) != 1 else ''} captured.\n"
                    "Status: **Unprocessed**\n"
                    "Next: Process lead."
                )
                return

            if not content:
                return

            lead_session.setdefault("notes", []).append(content)
            count = len(lead_session["notes"])
            try:
                saved = await asyncio.to_thread(save_lead_capture, lead_session, str(message.author))
            except Exception as exc:
                print(f"[chismebot] saving lead capture failed: {exc}")
                saved = None
            if not saved:
                await message.channel.send(LEAD_CAPTURE_SAVE_FAILED)
                return
            await message.channel.send(
                f"📝 Added to lead capture ({count} note{'s' if count != 1 else ''}). "
                "Keep going, or type `done`."
            )
            return

        # Interactive Chisme customer workspace
        chisme_session = chisme_sessions.get(message.author.id)
        if chisme_session:
            content = message.content.strip()
            step = chisme_session.get("step")

            contact_rows = response_rows(
                supabase.table("chisme_contacts")
                .select("*")
                .eq("id", chisme_session.get("contact_id"))
                .limit(1)
                .execute()
            )

            if not contact_rows:
                chisme_sessions.pop(message.author.id, None)
                await message.channel.send("I lost that customer card. Run `!chisme Name` and try again.")
                return

            contact = contact_rows[0]

            if step == "customer_menu":
                if content == "1":
                    chisme_session["step"] = "add_chisme"
                    await message.channel.send(
                        f"Tell me the chisme about **{contact.get('name')}**.\n"
                        "I'll save your next message to their journal."
                    )
                    return

                if content == "2":
                    chisme_session["step"] = "callback"
                    current_callback = contact.get("next_followup_date") or contact.get("next_contact_date")
                    await message.channel.send(
                        f"📅 Callback for **{contact.get('name')}**\n"
                        f"Current: {current_callback or 'None scheduled'}\n\n"
                        "1. Tomorrow\n"
                        "2. Next week\n"
                        "3. Two weeks\n"
                        "4. One month\n"
                        "5. Enter a date\n"
                        "6. No callback"
                    )
                    return

                if content == "3":
                    chisme_session["step"] = "temperature"
                    await message.channel.send(
                        f"What temperature should **{contact.get('name')}** be?\n"
                        "Enter a whole number from 0 to 100."
                    )
                    return

                if content == "4":
                    new_temp = max(51, min(99, int(contact.get("hotlist_temperature") or 51)))
                    # If this customer was in the Oven, remove the active-project row.
                    supabase.table("chisme_active").delete().eq("contact_id", contact["id"]).execute()
                    supabase.table("chisme_contacts").update({
                        "hotlist_temperature": new_temp,
                        "status": "lead",
                        "pipeline_stage": contact.get("pipeline_stage") or "New Lead",
                        "next_action": contact.get("next_action") or "Contact customer / schedule site visit",
                        "last_outcome": "Moved to Stovetop from Chisme workspace",
                        "updated_at": now_iso(),
                    }).eq("id", contact["id"]).execute()
                    add_note(
                        contact,
                        f"Moved to Stovetop at {new_temp}°.",
                        created_by=str(message.author),
                        note_type="chisme_movement",
                    )
                    chisme_sessions.pop(message.author.id, None)
                    await message.channel.send(
                        f"🍲 **{contact.get('name')}** moved to the Stovetop at {new_temp}°."
                    )
                    return

                if content == "5":
                    supabase.table("chisme_active").delete().eq("contact_id", contact["id"]).execute()
                    supabase.table("chisme_contacts").update({
                        "hotlist_temperature": 50,
                        "status": "lead",
                        "last_outcome": "Moved to Fridge from Chisme workspace",
                        "updated_at": now_iso(),
                    }).eq("id", contact["id"]).execute()
                    add_note(
                        contact,
                        "Moved to Fridge at 50°.",
                        created_by=str(message.author),
                        note_type="chisme_movement",
                    )
                    chisme_sessions.pop(message.author.id, None)
                    await message.channel.send(
                        f"🧊 **{contact.get('name')}** moved to the Fridge at 50°."
                    )
                    return

                if content == "6":
                    burner = next_available_burner(contact["id"])
                    if burner is None:
                        await message.channel.send(OVEN_FULL_REPLY)
                        return
                    supabase.table("chisme_contacts").update({
                        "hotlist_temperature": 100,
                        "status": "active_project",
                        "pipeline_stage": "Active Project",
                        "next_action": "Active project in oven",
                        "last_outcome": "Moved to Oven from Chisme workspace",
                        "updated_at": now_iso(),
                    }).eq("id", contact["id"]).execute()
                    set_active(
                        contact,
                        reason="Moved to Oven from Chisme workspace.",
                        burner_position=burner,
                        owner="Daniel",
                    )
                    add_note(
                        contact,
                        "Moved to Oven from Chisme workspace.",
                        created_by=str(message.author),
                        note_type="chisme_movement",
                    )
                    chisme_sessions.pop(message.author.id, None)
                    await message.channel.send(
                        f"🔥 **{contact.get('name')}** moved to the Oven.\n"
                        f"Oven slot: {burner}"
                    )
                    return

                if content == "7":
                    chisme_sessions.pop(message.author.id, None)
                    await message.channel.send("✅ Chisme workspace closed.")
                    return

                await message.channel.send("Reply with 1, 2, 3, 4, 5, 6, or 7.")
                return

            if step == "add_chisme":
                add_note(
                    contact,
                    content,
                    created_by=str(message.author),
                    note_type="chisme",
                )
                chisme_session["step"] = "customer_menu"
                await message.channel.send(
                    f"📝 Chisme saved for **{contact.get('name')}**.\n\n"
                    "1. Add more chisme\n"
                    "2. Set / change callback\n"
                    "3. Change temperature\n"
                    "4. Move to Stovetop\n"
                    "5. Move to Fridge\n"
                    "6. Move to Oven\n"
                    "7. Done"
                )
                return

            if step == "callback":
                if content == "5":
                    chisme_session["step"] = "callback_custom"
                    await message.channel.send("Type the callback date like `10/1/2026` or `2026-10-01`.")
                    return

                if content == "6":
                    supabase.table("chisme_contacts").update({
                        "next_followup_date": None,
                        "next_contact_date": None,
                        "updated_at": now_iso(),
                    }).eq("id", contact["id"]).execute()
                    add_note(
                        contact,
                        "Callback cleared.",
                        created_by=str(message.author),
                        note_type="callback",
                    )
                    chisme_sessions.pop(message.author.id, None)
                    await message.channel.send(
                        f"📅 No callback scheduled for **{contact.get('name')}**."
                    )
                    return

                if content == "4":
                    callback_date = (local_today() + timedelta(days=30)).isoformat()
                else:
                    callback_date = parse_followup_response(content)

                if not callback_date:
                    await message.channel.send("Reply with 1, 2, 3, 4, 5, or 6.")
                    return

                supabase.table("chisme_contacts").update({
                    "next_followup_date": callback_date,
                    "next_contact_date": callback_date,
                    "updated_at": now_iso(),
                }).eq("id", contact["id"]).execute()
                add_note(
                    contact,
                    f"Callback scheduled for {callback_date}.",
                    created_by=str(message.author),
                    note_type="callback",
                )
                chisme_sessions.pop(message.author.id, None)
                await message.channel.send(
                    f"📅 Callback set for **{contact.get('name')}**: {callback_date}"
                )
                return

            if step == "callback_custom":
                callback_date = parse_followup_response(content)
                if not callback_date:
                    await message.channel.send("Use a date like `10/1/2026` or `2026-10-01`.")
                    return

                supabase.table("chisme_contacts").update({
                    "next_followup_date": callback_date,
                    "next_contact_date": callback_date,
                    "updated_at": now_iso(),
                }).eq("id", contact["id"]).execute()
                add_note(
                    contact,
                    f"Callback scheduled for {callback_date}.",
                    created_by=str(message.author),
                    note_type="callback",
                )
                chisme_sessions.pop(message.author.id, None)
                await message.channel.send(
                    f"📅 Callback set for **{contact.get('name')}**: {callback_date}"
                )
                return

            if step == "temperature":
                try:
                    new_temp = int(content)
                except ValueError:
                    await message.channel.send("Enter a whole number from 0 to 100.")
                    return

                if new_temp < 0 or new_temp > 100:
                    await message.channel.send("Enter a number from 0 to 100.")
                    return

                updates = {
                    "hotlist_temperature": new_temp,
                    "updated_at": now_iso(),
                }

                if new_temp >= 100:
                    updates.update({
                        "status": "active_project",
                        "pipeline_stage": "Active Project",
                        "next_action": "Active project in oven",
                    })
                    burner = next_available_burner(contact["id"])
                    if burner is None:
                        await message.channel.send(OVEN_FULL_REPLY)
                        return
                    set_active(
                        contact,
                        reason="Temperature changed to 100° from Chisme workspace.",
                        burner_position=burner,
                        owner="Daniel",
                    )
                    destination = "Oven"
                elif new_temp >= 51:
                    supabase.table("chisme_active").delete().eq("contact_id", contact["id"]).execute()
                    updates["status"] = "lead"
                    destination = "Stovetop"
                else:
                    supabase.table("chisme_active").delete().eq("contact_id", contact["id"]).execute()
                    updates["status"] = "lead"
                    destination = "Fridge"

                supabase.table("chisme_contacts").update(updates).eq("id", contact["id"]).execute()
                add_note(
                    contact,
                    f"Temperature changed to {new_temp}°.",
                    created_by=str(message.author),
                    note_type="chisme_temperature",
                )
                chisme_sessions.pop(message.author.id, None)
                await message.channel.send(
                    f"🌡 **{contact.get('name')}** is now {new_temp}° — {destination}."
                )
                return

        # Interactive Stovetop workspace
        stovetop_session = stovetop_sessions.get(message.author.id)
        if stovetop_session:
            content = message.content.strip()
            step = stovetop_session.get("step")

            if step == "select_customer":
                if not content.isdigit():
                    await message.channel.send("Reply with the customer number, or `cancel`.")
                    return

                index = int(content) - 1
                customers = stovetop_session.get("customers") or []
                if index < 0 or index >= len(customers):
                    await message.channel.send("That number isn't on the Stovetop. Try again.")
                    return

                contact = customers[index]
                stovetop_session["contact_id"] = contact["id"]
                stovetop_session["contact_name"] = contact.get("name") or "Unknown"
                stovetop_session["step"] = "customer_menu"

                await message.channel.send(
                    f"🍲 **{contact.get('name')}**\n"
                    f"🌡 {contact.get('hotlist_temperature') or 51}° — "
                    f"{contact.get('pipeline_stage') or 'Stage not set'}\n"
                    f"Next: {contact.get('next_action') or 'No next action set'}\n\n"
                    "**What do you want to do?**\n"
                    "1. 📝 Add chisme\n"
                    "2. ➡️ Update pipeline stage\n"
                    "3. 📅 Set a callback\n"
                    "4. 🌡 Change temperature\n"
                    "5. 🧊 Move to Fridge\n"
                    "6. 🔥 Move to Oven\n"
                    "7. ❌ Cancel"
                )
                return

            contact_rows = response_rows(
                supabase.table("chisme_contacts")
                .select("*")
                .eq("id", stovetop_session.get("contact_id"))
                .limit(1)
                .execute()
            )

            if not contact_rows:
                stovetop_sessions.pop(message.author.id, None)
                await message.channel.send("I lost that customer card. Run `!stovetop` and try again.")
                return

            contact = contact_rows[0]

            if step == "customer_menu":
                if content == "1":
                    stovetop_session["step"] = "add_chisme"
                    await message.channel.send(
                        f"Tell me the chisme about **{contact.get('name')}**.\n"
                        "I'll save your next message to their journal."
                    )
                    return

                if content == "2":
                    stovetop_session["step"] = "pipeline_stage"
                    await message.channel.send(
                        f"Where is **{contact.get('name')}** right now?\n\n"
                        "1. Site Visit Completed\n"
                        "2. Estimate Ready\n"
                        "3. Estimate Sent\n"
                        "4. Follow-up Completed\n"
                        "5. Work Paused\n"
                        "6. Other"
                    )
                    return

                if content == "3":
                    stovetop_session["step"] = "callback"
                    await message.channel.send(
                        f"When should we contact **{contact.get('name')}** again?\n\n"
                        "1. Tomorrow\n"
                        "2. Next week\n"
                        "3. Two weeks\n"
                        "4. Type a date like `10/1/2026`\n"
                        "5. No callback"
                    )
                    return

                if content == "4":
                    stovetop_session["step"] = "temperature"
                    await message.channel.send(
                        f"What temperature should **{contact.get('name')}** be?\n"
                        "Enter a whole number from 0 to 100."
                    )
                    return

                if content == "5":
                    supabase.table("chisme_contacts").update({
                        "hotlist_temperature": 50,
                        "status": "lead",
                        "last_outcome": "Moved to Fridge",
                        "updated_at": now_iso(),
                    }).eq("id", contact["id"]).execute()
                    add_note(
                        contact,
                        "Moved from Stovetop to Fridge.",
                        created_by=str(message.author),
                        note_type="stovetop_movement",
                    )
                    stovetop_sessions.pop(message.author.id, None)
                    await message.channel.send(
                        f"🧊 **{contact.get('name')}** moved to the Fridge at 50°."
                    )
                    return

                if content == "6":
                    burner = next_available_burner(contact["id"])
                    if burner is None:
                        await message.channel.send(OVEN_FULL_REPLY)
                        return
                    supabase.table("chisme_contacts").update({
                        "hotlist_temperature": 100,
                        "status": "active_project",
                        "pipeline_stage": "Active Project",
                        "next_action": "Active project in oven",
                        "last_outcome": "Moved to Oven",
                        "updated_at": now_iso(),
                    }).eq("id", contact["id"]).execute()
                    set_active(
                        contact,
                        reason="Moved to Oven from interactive Stovetop.",
                        burner_position=burner,
                        owner="Daniel",
                    )
                    add_note(
                        contact,
                        "Moved from Stovetop to Oven.",
                        created_by=str(message.author),
                        note_type="stovetop_movement",
                    )
                    stovetop_sessions.pop(message.author.id, None)
                    await message.channel.send(
                        f"🔥 **{contact.get('name')}** moved to the Oven.\n"
                        f"Oven slot: {burner}"
                    )
                    return

                if content == "7":
                    stovetop_sessions.pop(message.author.id, None)
                    await message.channel.send("👍 Stovetop closed. Nothing changed.")
                    return

                await message.channel.send("Reply with 1, 2, 3, 4, 5, 6, or 7.")
                return

            if step == "add_chisme":
                add_note(
                    contact,
                    content,
                    created_by=str(message.author),
                    note_type="chisme",
                )
                stovetop_sessions.pop(message.author.id, None)
                await message.channel.send(
                    f"📝 Chisme saved for **{contact.get('name')}**.\n"
                    "Run `!stovetop` when you're ready for the next thing."
                )
                return

            if step == "pipeline_stage":
                stage_map = {
                    "1": ("Site Visit Completed", 60, "Write estimate notes"),
                    "2": ("Estimate Ready", 70, "Send estimate"),
                    "3": ("Estimate Sent", 80, "Follow up"),
                    "4": ("Follow-up Completed", 90, "Await approval"),
                    "5": ("Work Paused", contact.get("hotlist_temperature") or 60,
                          "Check in with customer about resuming work"),
                }

                if content == "6":
                    stovetop_session["step"] = "custom_pipeline_stage"
                    await message.channel.send("What stage should I use?")
                    return

                if content not in stage_map:
                    await message.channel.send("Reply with 1, 2, 3, 4, 5, or 6.")
                    return

                stage_name, temp, next_action = stage_map[content]
                supabase.table("chisme_contacts").update({
                    "pipeline_stage": stage_name,
                    "hotlist_temperature": temp,
                    "next_action": next_action,
                    "last_outcome": f"Pipeline stage updated: {stage_name}",
                    "updated_at": now_iso(),
                }).eq("id", contact["id"]).execute()
                add_note(
                    contact,
                    f"Pipeline stage updated to {stage_name}. Next: {next_action}.",
                    created_by=str(message.author),
                    note_type="hotlist_progress",
                )
                stovetop_sessions.pop(message.author.id, None)
                await message.channel.send(
                    f"✅ **{contact.get('name')}** updated.\n"
                    f"🌡 {temp}° — {stage_name}\n"
                    f"Next: {next_action}"
                )
                return

            if step == "custom_pipeline_stage":
                stage_name = content[:120]
                supabase.table("chisme_contacts").update({
                    "pipeline_stage": stage_name,
                    "last_outcome": f"Pipeline stage updated: {stage_name}",
                    "updated_at": now_iso(),
                }).eq("id", contact["id"]).execute()
                add_note(
                    contact,
                    f"Pipeline stage updated to {stage_name}.",
                    created_by=str(message.author),
                    note_type="hotlist_progress",
                )
                stovetop_sessions.pop(message.author.id, None)
                await message.channel.send(
                    f"✅ **{contact.get('name')}** stage set to **{stage_name}**.\n"
                    f"Next action left as: {contact.get('next_action') or 'not set'}"
                )
                return

            if step == "callback":
                callback_date = parse_followup_response(content)

                if content == "5":
                    supabase.table("chisme_contacts").update({
                        "next_followup_date": None,
                        "next_contact_date": None,
                        "updated_at": now_iso(),
                    }).eq("id", contact["id"]).execute()
                    add_note(
                        contact,
                        "Callback cleared.",
                        created_by=str(message.author),
                        note_type="callback",
                    )
                    stovetop_sessions.pop(message.author.id, None)
                    await message.channel.send(
                        f"📅 No callback scheduled for **{contact.get('name')}**."
                    )
                    return

                if not callback_date:
                    await message.channel.send(
                        "I couldn't read that date. Use `MM/DD/YYYY` or `YYYY-MM-DD`, "
                        "or reply 1, 2, 3, or 5."
                    )
                    return

                supabase.table("chisme_contacts").update({
                    "next_followup_date": callback_date,
                    "next_contact_date": callback_date,
                    "updated_at": now_iso(),
                }).eq("id", contact["id"]).execute()
                add_note(
                    contact,
                    f"Callback scheduled for {callback_date}.",
                    created_by=str(message.author),
                    note_type="callback",
                )
                stovetop_sessions.pop(message.author.id, None)
                await message.channel.send(
                    f"📅 Callback set for **{contact.get('name')}**: {callback_date}"
                )
                return

            if step == "temperature":
                try:
                    new_temp = int(content)
                except ValueError:
                    await message.channel.send("Enter a whole number from 0 to 100.")
                    return

                if new_temp < 0 or new_temp > 100:
                    await message.channel.send("Enter a number from 0 to 100.")
                    return

                updates = {
                    "hotlist_temperature": new_temp,
                    "updated_at": now_iso(),
                }

                if new_temp >= 100:
                    burner = next_available_burner(contact["id"])
                    if burner is None:
                        await message.channel.send(OVEN_FULL_REPLY)
                        return
                    updates.update({
                        "status": "active_project",
                        "pipeline_stage": "Active Project",
                        "next_action": "Active project in oven",
                    })
                    set_active(
                        contact,
                        reason="Temperature changed to 100° from interactive Stovetop.",
                        burner_position=burner,
                        owner="Daniel",
                    )
                    destination = "Oven"
                elif new_temp >= 51:
                    destination = "Stovetop"
                else:
                    destination = "Fridge"

                supabase.table("chisme_contacts").update(updates).eq("id", contact["id"]).execute()
                add_note(
                    contact,
                    f"Temperature changed to {new_temp}°.",
                    created_by=str(message.author),
                    note_type="stovetop_temperature",
                )
                stovetop_sessions.pop(message.author.id, None)

                await message.channel.send(
                    f"🌡 **{contact.get('name')}** is now {new_temp}° — {destination}."
                )
                return

        # Hotlist site visit note capture
        hotlist_session = hotlist_note_sessions.get(message.author.id)
        if hotlist_session:
            content = message.content.strip()

            contact_rows = response_rows(
                supabase.table("chisme_contacts")
                .select("*")
                .eq("id", hotlist_session["contact_id"])
                .limit(1)
                .execute()
            )

            if not contact_rows:
                del hotlist_note_sessions[message.author.id]
                await message.channel.send("I lost that customer card.")
                return

            contact = contact_rows[0]

            add_note(
                contact,
                content,
                created_by=str(message.author),
                note_type="site_visit_notes",
            )

            del hotlist_note_sessions[message.author.id]

            await message.channel.send(
                f"📝 Site visit notes saved for **{contact.get('name')}**.\n"
                f"When the estimate notes are complete, use:\n"
                f"`!stovetop {contact.get('name')} notes`"
            )
            return

        # Oven removal workflow
        session = cremove_sessions.get(message.author.id)
        if not session:
            return

        content = message.content.strip()
        contact = session["contact"]

        reason_map = {
            "1": ("not_ready", "Not ready / needs to reschedule"),
            "2": ("not_responding", "Not responding"),
            "3": ("chose_someone_else", "Chose someone else"),
            "4": ("changed_mind", "Changed mind"),
            "5": ("job_completed", "Job completed"),
            "6": ("other", "Other"),
        }

        if session["step"] == "reason":
            if content not in reason_map:
                await message.channel.send("Reply with 1, 2, 3, 4, 5, or 6.")
                return

            reason_key, reason_label = reason_map[content]

            if content == "6":
                session["reason_key"] = "other"
                session["step"] = "custom_reason"
                await message.channel.send("What is the reason?")
                return

            session["reason_key"] = reason_key
            session["reason_label"] = reason_label
            session["base_temp"] = contact.get("hotlist_temperature") or 0
            session["step"] = "followup"

            await message.channel.send(
                f"When should we follow up with **{contact.get('name')}**?\n\n"
                "1. 1 week\n"
                "2. 2 weeks\n"
                "3. 1 month\n"
                "4. Custom date like `7/3/2026`\n"
                "5. No follow-up"
            )
            return

        if session["step"] == "custom_reason":
            session["reason_label"] = content
            session["base_temp"] = contact.get("hotlist_temperature") or 0
            session["step"] = "followup"

            await message.channel.send(
                f"When should we follow up with **{contact.get('name')}**?\n\n"
                "1. 1 week\n"
                "2. 2 weeks\n"
                "3. 1 month\n"
                "4. Custom date like `7/3/2026`\n"
                "5. No follow-up"
            )
            return

        if session["step"] == "followup":
            followup_date = None

            if content == "1":
                followup_date = (local_today() + timedelta(days=7)).isoformat()
            elif content == "2":
                followup_date = (local_today() + timedelta(days=14)).isoformat()
            elif content == "3":
                followup_date = (local_today() + timedelta(days=30)).isoformat()
            elif content == "4":
                session["step"] = "custom_date"
                await message.channel.send("Type the follow-up date like `7/3/2026`.")
                return
            elif content == "5":
                followup_date = None
            else:
                await message.channel.send("Reply with 1, 2, 3, 4, or 5.")
                return

            session["followup_date"] = followup_date
            session["step"] = "note"
            await message.channel.send("Add a note for the chisme log:")
            return

        if session["step"] == "custom_date":
            parsed_date = parse_followup_response(content)
            if not parsed_date:
                await message.channel.send("Use a date like `7/3/2026` or `2026-07-03`.")
                return

            session["followup_date"] = parsed_date
            session["step"] = "note"
            await message.channel.send("Add a note for the chisme log:")
            return

        if session["step"] == "note":
            followup_date = session.get("followup_date")
            reason_label = session["reason_label"]
            reason_key = session["reason_key"]
            base_temp = session.get("base_temp", contact.get("hotlist_temperature") or 0)
            new_temp = derive_temperature_from_removal(reason_key, base_temp)
            user_note = content

            supabase.table("chisme_active").delete().eq("contact_id", contact["id"]).execute()

            updates = {
                "hotlist_temperature": new_temp,
                "last_outcome": f"Took out of oven: {reason_label}",
                "updated_at": now_iso(),
            }

            if reason_key in {"chose_someone_else", "changed_mind", "job_completed"}:
                updates["status"] = "closed"
                updates["next_action"] = "None"
            else:
                updates["status"] = "lead"
                updates["pipeline_stage"] = "New Lead"
                updates["next_action"] = "Follow up" if followup_date else "Contact customer / schedule site visit"

            if followup_date:
                updates["next_followup_date"] = followup_date
                updates["next_contact_date"] = followup_date

            supabase.table("chisme_contacts").update(updates).eq("id", contact["id"]).execute()

            add_note(
                contact,
                (
                    f"Project moved out of the Oven.\n\n"
                    f"Reason: {reason_label}\n"
                    f"Follow-up: {followup_date or 'none'}\n"
                    f"Note: {user_note}"
                ),
                created_by=str(message.author),
                note_type="active_removed",
            )

            del cremove_sessions[message.author.id]

            await message.channel.send(
                f"✅ Took **{contact.get('name')}** out of the Oven.\n"
                f"Reason: {reason_label}\n"
                f"Follow-up: {followup_date or 'none'}"
            )
