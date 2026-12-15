import asyncio
import base64
import hashlib
import json
import os
import random
import re
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Literal, NotRequired, Optional, Tuple, TypedDict, TypeVar
from urllib import request
from urllib.parse import urlparse

import discord
from discord.ext import commands
from openai.types.chat import ChatCompletionContentPartParam, ChatCompletionUserMessageParam
from openai.types.shared_params import ResponseFormatJSONSchema
from postgrest.exceptions import APIError
from bots.chismebot import insert_contact_note
from bots.errors import listener_failure_reply, log_failure, new_ref, safe_send
from config import AI_SETTINGS, client
from supabase import create_client
from bots.clock import today as local_today

SUPABASE_URL = os.getenv("SUPABASE_URL", "")
SUPABASE_KEY = os.getenv("SUPABASE_SERVICE_ROLE_KEY", "")
supabase = create_client(SUPABASE_URL, SUPABASE_KEY)


# ---------- CRUDOBOT RECEIPT SCANNING ----------

class ReceiptSession(TypedDict):
    project: Dict[str, Any]
    customer_name: str
    parsed: Dict[str, Any]
    filename: str
    sha256: str
    created_at: datetime
    # The local day the preview named for an undated receipt, so a SAVE after midnight keeps it.
    fallback_date: NotRequired[date]


receipt_parse_sessions: Dict[Tuple[int, int], ReceiptSession] = {}
RECEIPT_SESSION_TTL = timedelta(minutes=10)
RECEIPT_SAVE_WORDS = {"save"}
RECEIPT_CANCEL_WORDS = {"cancel", "discard"}


def receipt_now() -> datetime:
    """Aware UTC clock for receipt preview expiry; kept in memory, never written to Supabase."""
    return datetime.now(timezone.utc)


def receipt_session_key(channel_id: int, author_id: int) -> Tuple[int, int]:
    return (channel_id, author_id)


def receipt_confirmation_action(text: str) -> Optional[Literal["save", "cancel"]]:
    """'save' or 'cancel' for an explicit reply to a receipt preview, else None."""
    answer = text.strip().lower()
    if answer in RECEIPT_SAVE_WORDS:
        return "save"
    if answer in RECEIPT_CANCEL_WORDS:
        return "cancel"
    return None


def receipt_session_expired(session: ReceiptSession, now: datetime) -> bool:
    return now - session["created_at"] >= RECEIPT_SESSION_TTL


def prune_expired_receipt_sessions(sessions: Dict[Tuple[int, int], ReceiptSession], now: datetime) -> None:
    for key in [k for k, s in sessions.items() if receipt_session_expired(s, now)]:
        del sessions[key]

SUPPORTED_RECEIPT_TYPES = {
    "application/pdf",
    "image/jpeg",
    "image/png",
    "image/webp",
}

RECEIPT_JSON_SCHEMA: Dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "properties": {
        "vendor": {"type": "string"},
        "transaction_date": {"type": ["string", "null"]},
        "receipt_number": {"type": ["string", "null"]},
        "transaction_type": {"type": "string", "enum": ["purchase", "return"]},
        "subtotal": {"type": "number"},
        "tax": {"type": "number"},
        "total": {"type": "number"},
        "currency": {"type": "string"},
        "notes": {"type": ["string", "null"]},
        "items": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "properties": {
                    "line_type": {"type": "string", "enum": ["purchase", "return"]},
                    "sku": {"type": ["string", "null"]},
                    "description": {"type": "string"},
                    "quantity": {"type": "number"},
                    "unit": {"type": "string"},
                    "unit_price": {"type": "number"},
                    "line_total": {"type": "number"},
                    "category": {"type": "string"},
                },
                "required": [
                    "line_type", "sku", "description", "quantity", "unit",
                    "unit_price", "line_total", "category"
                ],
            },
        },
    },
    "required": [
        "vendor", "transaction_date", "receipt_number", "transaction_type",
        "subtotal", "tax", "total", "currency", "notes", "items"
    ],
}

# ---------- CRUDOBOT DATA FILES ----------
# You will reformat historic data into these files.
# Crudobot assumes these exist, but handles missing/empty files safely.

JOB_COSTING_FILE = Path("crudo_job_costing.json")
NARRATIVE_FILE = Path("crudo_narrative_data.json")
ESTIMATE_HISTORY_FILE = Path("crudo_estimate_history.json")

# Optional refreshed data from other bots.
# Metichebot pushes raw time to DATA_SERVICE_URL/tasks.
DATA_SERVICE_URL = os.getenv("DATA_SERVICE_URL", "").rstrip("/")

CRUDOBOT_PHRASES = [
    "the invoice wore sunglasses indoors",
    "a raccoon with a clipboard would like a word",
    "sometimes the drywall knows too much",
    "the spreadsheet sneezed and called it overhead",
    "a tiny accountant lives in the caulk gun",
    "measure twice, panic once",
    "the lumber is gossiping again",
    "the jobsite has entered its cryptid era",
]


# ---------- BASIC JSON HELPERS ----------

def now_iso() -> str:
    return datetime.now().isoformat()


def load_json(path: Path, default: Any) -> Any:
    if path.exists():
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    return default


def save_json(path: Path, data: Any) -> None:
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)


def money(value: Any) -> float:
    try:
        return float(str(value).replace("$", "").replace(",", "").strip())
    except Exception:
        return 0.0


def number(value: Any) -> float:
    try:
        return float(str(value).replace(",", "").strip())
    except Exception:
        return 0.0


_MONEY_INPUT = re.compile(r"\$?(?:(?:\d{1,10}|\d{1,3}(?:,\d{3})+)(?:\.\d{1,2})?|\.\d{1,2})")


def parse_money_input(raw: str) -> Optional[float]:
    """Reads a typed dollar amount like `1250`, `$1,250.00` or `.5`; None when it is not one."""
    text = (raw or "").strip()
    if not _MONEY_INPUT.fullmatch(text):
        return None
    digits = text.replace("$", "").replace(",", "")
    if len(digits.split(".")[0]) > 10:
        return None
    return round(float(digits), 2)


def parse_followup_date(raw: str) -> Optional[str]:
    """Reads `YYYY-MM-DD` or `MM/DD/YYYY` into an ISO date string; None when it is not a real date."""
    text = (raw or "").strip()
    for fmt in ("%Y-%m-%d", "%m/%d/%Y"):
        try:
            return datetime.strptime(text, fmt).date().isoformat()
        except ValueError:
            pass
    return None


def short(text: str, limit: int = 220) -> str:
    text = (text or "").replace("\n", " · ").strip()
    return text[:limit] + ("..." if len(text) > limit else "")


def crudo_phrase() -> str:
    return random.choice(CRUDOBOT_PHRASES)


def fetch_json_url(url: str, default: Any) -> Any:
    try:
        with request.urlopen(url, timeout=8) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception:
        return default


# ---------- DATA ACCESS ----------

def load_job_costing_reports() -> List[Dict[str, Any]]:
    return load_json(JOB_COSTING_FILE, [])


def load_narratives() -> List[Dict[str, Any]]:
    return load_json(NARRATIVE_FILE, [])


def save_narratives(items: List[Dict[str, Any]]) -> None:
    save_json(NARRATIVE_FILE, items)


def load_estimate_history() -> List[Dict[str, Any]]:
    return load_json(ESTIMATE_HISTORY_FILE, [])


def save_estimate_history(items: List[Dict[str, Any]]) -> None:
    save_json(ESTIMATE_HISTORY_FILE, items)


def fetch_metiche_raw_time() -> Dict[str, Any]:
    if not DATA_SERVICE_URL:
        return {}
    return fetch_json_url(f"{DATA_SERVICE_URL}/tasks", {})




# ---------- RECEIPT HELPERS ----------

def clean_receipt_payload(payload: Dict[str, Any]) -> Dict[str, Any]:
    payload = dict(payload or {})
    payload["vendor"] = (payload.get("vendor") or "Unknown vendor").strip()
    tx_type = str(payload.get("transaction_type") or "purchase").lower()
    payload["transaction_type"] = tx_type if tx_type in {"purchase", "return"} else "purchase"
    payload["subtotal"] = round(abs(money(payload.get("subtotal"))), 2)
    payload["tax"] = round(abs(money(payload.get("tax"))), 2)
    payload["total"] = round(abs(money(payload.get("total"))), 2)
    payload["currency"] = payload.get("currency") or "USD"

    cleaned = []
    for raw in payload.get("items") or []:
        quantity = abs(number(raw.get("quantity")))
        unit_price = abs(money(raw.get("unit_price")))
        line_total = abs(money(raw.get("line_total")))
        if not line_total and quantity and unit_price:
            line_total = quantity * unit_price
        description = (raw.get("description") or "").strip()
        if not description or quantity == 0:
            continue
        line_type = str(raw.get("line_type") or payload["transaction_type"]).lower()
        if line_type not in {"purchase", "return"}:
            line_type = payload["transaction_type"]
        cleaned.append({
            "line_type": line_type,
            "sku": (raw.get("sku") or "").strip() or None,
            "description": description,
            "quantity": quantity,
            "unit": (raw.get("unit") or "each").strip(),
            "unit_price": round(unit_price, 2),
            "line_total": round(line_total, 2),
            "category": (raw.get("category") or "uncategorized").strip(),
        })
    payload["items"] = cleaned
    return payload


# OpenRouter's default PDF handling can read nothing from a scan or screenshot saved as PDF (bug #304);
# its mistral-ocr engine reads both those and PDFs with a text layer, whatever the model.
OPENROUTER_PDF_PLUGINS = [{"id": "file-parser", "pdf": {"engine": "mistral-ocr"}}]


def uses_openrouter(base_url: Optional[str]) -> bool:
    host = urlparse(base_url or "").hostname or ""
    return host == "openrouter.ai" or host.endswith(".openrouter.ai")


def parse_receipt_with_openai(filename: str, content_type: str, file_bytes: bytes) -> Dict[str, Any]:
    prompt = (
        "Extract this contractor purchase or return receipt into the required schema. Capture every "
        "material, tool, or equipment line with SKU when visible, quantity, purchasing unit, unit price, "
        "line total, and a practical construction category. Determine whether the receipt is a purchase "
        "or return. For a return receipt use transaction_type=return and line_type=return. Keep all dollar "
        "amounts positive; Crudobot will apply the accounting sign from transaction_type. Do not invent "
        "missing values. Use 0 for unknown numeric values and null for unknown identifiers or dates."
    )

    encoded = base64.b64encode(file_bytes).decode("ascii")
    data_url = f"data:{content_type};base64,{encoded}"
    receipt_part: ChatCompletionContentPartParam
    if content_type == "application/pdf":
        receipt_part = {"type": "file", "file": {"filename": filename, "file_data": data_url}}
    else:
        receipt_part = {"type": "image_url", "image_url": {"url": data_url, "detail": "high"}}

    receipt_message: ChatCompletionUserMessageParam = {
        "role": "user",
        "content": [receipt_part, {"type": "text", "text": prompt}],
    }
    receipt_format: ResponseFormatJSONSchema = {"type": "json_schema", "json_schema": {
        "name": "crudobot_contractor_receipt",
        "strict": True,
        "schema": RECEIPT_JSON_SCHEMA,
    }}
    # OpenAI rejects an unknown `plugins` field, so it is sent only to OpenRouter.
    extra: Dict[str, Any] = {}
    if content_type == "application/pdf" and uses_openrouter(AI_SETTINGS.base_url):
        extra["extra_body"] = {"plugins": OPENROUTER_PDF_PLUGINS}
    completion = client.chat.completions.create(
        model=AI_SETTINGS.receipt_model,
        messages=[receipt_message],
        response_format=receipt_format,
        **extra,
    )
    message = completion.choices[0].message if completion.choices else None
    if message is not None and message.refusal:
        raise ValueError(f"The receipt parser refused: {message.refusal}")
    raw = message.content if message is not None else None
    if not raw:
        raise ValueError("The receipt parser returned no data.")
    return clean_receipt_payload(json.loads(raw))


def receipt_date_line(parsed: Dict[str, Any], today: date) -> str:
    """Names the date save_crudo_receipt will store: the receipt's own, else the local day."""
    if parsed.get("transaction_date"):
        return f"Date: {parsed['transaction_date']}"
    return f"Date: {today.isoformat()} (today, no date found on the receipt)"


def receipt_has_usable_data(parsed: Dict[str, Any]) -> bool:
    """False when the parser read nothing worth saving: no line items and a zero total."""
    return bool(parsed.get("items")) or money(parsed.get("total")) != 0


def format_receipt_preview(project: Dict[str, Any], customer_name: str, parsed: Dict[str, Any], filename: str,
                           today: date) -> str:
    lines = [
        "🧾 **CRUDOBOT RECEIPT PREVIEW**",
        f"Project: **{customer_name} — {project.get('project_name')}**",
        f"File: `{filename}`",
        f"Vendor: **{parsed.get('vendor')}**",
        receipt_date_line(parsed, today),
        f"Receipt/order: {parsed.get('receipt_number') or 'unknown'}",
        f"Type: **{str(parsed.get('transaction_type', 'purchase')).upper()}**",
        "",
        "**Harvested line items**",
    ]
    for i, item in enumerate(parsed.get("items") or [], 1):
        sign = "RETURN · " if item.get("line_type") == "return" else ""
        lines.append(
            f"{i}. {sign}{item.get('quantity'):g} {item.get('unit')} · "
            f"{item.get('description')} · ${item.get('line_total', 0):,.2f}"
            + (f" · SKU {item.get('sku')}" if item.get("sku") else "")
        )
    if not parsed.get("items"):
        lines.append("⚠️ No usable line items were found.")
    lines.extend([
        "",
        f"Subtotal: ${parsed.get('subtotal', 0):,.2f}",
        f"Tax: ${parsed.get('tax', 0):,.2f}",
        f"Total: **${parsed.get('total', 0):,.2f}**",
        "",
        "Reply **SAVE** in this channel to add this transaction to Crudobot job costing.",
        "Reply **CANCEL** to discard it. Nothing has been saved yet. "
        f"This preview expires in {int(RECEIPT_SESSION_TTL.total_seconds() // 60)} minutes.",
    ])
    return "\n".join(lines)


def save_crudo_receipt(session: ReceiptSession) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
    parsed = session["parsed"]
    project = session["project"]
    tx_payload = {
        "project_id": project["id"],
        "transaction_type": parsed.get("transaction_type") or "purchase",
        "vendor": parsed.get("vendor") or "Unknown vendor",
        "transaction_date": parsed.get("transaction_date") or session.get("fallback_date", local_today()).isoformat(),
        "receipt_number": parsed.get("receipt_number"),
        "file_sha256": session["sha256"],
        "subtotal": parsed.get("subtotal") or 0,
        "tax": parsed.get("tax") or 0,
        "total": parsed.get("total") or 0,
        "source": "receipt_scan",
        "notes": parsed.get("notes"),
        "updated_at": now_iso(),
    }
    rows = sb_rows(supabase.table("crudo_material_transactions").insert(tx_payload).execute())
    if not rows:
        raise RuntimeError("Crudobot transaction insert returned no row.")
    tx = rows[0]

    item_rows = []
    for item in parsed.get("items") or []:
        item_rows.append({
            "transaction_id": tx["id"],
            "project_id": project["id"],
            "project_material_id": None,
            "sku": item.get("sku"),
            "item_name": item.get("description"),
            "quantity": item.get("quantity") or 0,
            "unit": item.get("unit") or "each",
            "unit_price": item.get("unit_price") or 0,
            "line_total": item.get("line_total") or 0,
            "category": item.get("category") or "uncategorized",
        })
    if item_rows:
        supabase.table("crudo_material_transaction_items").insert(item_rows).execute()
    return tx, item_rows


def receipt_duplicate(project_id: str, parsed: Dict[str, Any], sha256: str) -> Optional[Dict[str, Any]]:
    """A saved transaction for this project with the same receipt number, or else the same file."""
    receipt_number = parsed.get("receipt_number")
    column, value = ("receipt_number", receipt_number) if receipt_number else ("file_sha256", sha256)
    rows = sb_rows(
        supabase.table("crudo_material_transactions")
        .select("id,vendor,total,transaction_type,receipt_number")
        .eq("project_id", project_id)
        .eq(column, value)
        .limit(1)
        .execute()
    )
    return rows[0] if rows else None


def find_projects_for_receipt(query: str) -> List[Tuple[Dict[str, Any], str]]:
    q = (query or "").strip()
    if not q:
        return []

    projects = sb_rows(
        supabase.table("crudo_projects")
        .select("*")
        .ilike("project_name", f"%{q}%")
        .order("created_at", desc=True)
        .limit(20)
        .execute()
    )

    contacts = find_chisme_contacts(q)
    for contact in contacts:
        for project in list_crudo_projects(contact["id"], include_completed=True):
            if not any(p.get("id") == project.get("id") for p in projects):
                projects.append(project)

    contact_ids = list({p["contact_id"] for p in projects if p.get("contact_id")})
    names = {}
    if contact_ids:
        contact_rows = sb_rows(
            supabase.table("chisme_contacts")
            .select("id,name")
            .in_("id", contact_ids)
            .execute()
        )
        names = {r.get("id"): r.get("name") or "Unknown customer" for r in contact_rows}

    result = [(p, names.get(p.get("contact_id"), "Unknown customer")) for p in projects]
    result.sort(key=lambda pair: (pair[1].lower(), str(pair[0].get("project_name") or "").lower()))
    return result


async def choose_project_for_receipt(
    ctx: commands.Context, bot: commands.Bot, query: str
) -> Optional[Tuple[Dict[str, Any], str]]:
    matches = find_projects_for_receipt(query)
    if not matches:
        await ctx.send(f"I couldn't find a Crudobot project matching `{query}`.")
        return None
    if len(matches) == 1:
        return matches[0]

    lines = ["Which project does this receipt belong to?"]
    for i, (project, customer_name) in enumerate(matches[:10], 1):
        status = project.get("status") or "active"
        lines.append(f"{i}. {customer_name} — {project.get('project_name')} ({status})")
    await ctx.send("\n".join(lines))
    reply = await ask(ctx, bot, "Reply with the number.")
    if not reply.isdigit() or not (1 <= int(reply) <= min(len(matches), 10)):
        await ctx.send("I couldn't match that project.")
        return None
    return matches[int(reply) - 1]


# ---------- LIVE CRUDOBOT PROJECTS (SUPABASE) ----------

def require_supabase() -> bool:
    return supabase is not None

def sb_rows(response: object) -> List[Dict[str, Any]]:
    return getattr(response, "data", None) or []

def find_chisme_contacts(query: str) -> List[Dict[str, Any]]:
    if not require_supabase():
        return []
    q = (query or "").strip()
    if not q:
        return []
    response = (
        supabase.table("chisme_contacts")
        .select("id,name,phone,email,address")
        .ilike("name", f"%{q}%")
        .limit(10)
        .execute()
    )
    rows = sb_rows(response)
    rows.sort(key=lambda r: (
        0 if str(r.get("name", "")).lower() == q.lower() else 1,
        str(r.get("name", "")).lower()
    ))
    return rows

def find_chisme_contacts_by_leading_words(query: str) -> List[Dict[str, Any]]:
    # "Jon Roberts shed assembly" -> try "Jon Roberts shed", then "Jon Roberts", then "Jon".
    words = (query or "").split()[:6]
    for n in range(len(words) - 1, 0, -1):
        rows = find_chisme_contacts(" ".join(words[:n]))
        if rows:
            return rows
    return []

def list_crudo_projects(contact_id: Optional[str] = None, include_completed: bool = False) -> List[Dict[str, Any]]:
    if not require_supabase():
        return []
    query = supabase.table("crudo_projects").select("*")
    if contact_id:
        query = query.eq("contact_id", contact_id)
    if not include_completed:
        query = query.neq("status", "completed")
    return sb_rows(query.order("created_at", desc=True).execute())

def get_crudo_project_tasks(project_id: str) -> List[Dict[str, Any]]:
    if not require_supabase():
        return []
    return sb_rows(
        supabase.table("crudo_project_tasks")
        .select("*")
        .eq("project_id", project_id)
        .order("task_order")
        .order("created_at")
        .execute()
    )

def create_crudo_project(contact_id: str, project_name: str) -> Dict[str, Any]:
    response = supabase.table("crudo_projects").insert({
        "contact_id": contact_id,
        "project_name": project_name.strip(),
        "status": "active",
        "started_at": now_iso(),
        "updated_at": now_iso(),
    }).execute()
    rows = sb_rows(response)
    if not rows:
        raise RuntimeError("Supabase did not return the new project.")
    return rows[0]

def next_task_order(project_id: str) -> int:
    orders = [int(t.get("task_order") or 0) for t in get_crudo_project_tasks(project_id)]
    return max(orders, default=0) + 1

def create_crudo_tasks(project_id: str, task_names: List[str]) -> List[Dict[str, Any]]:
    cleaned = [t.strip(" \t-*•0123456789.)") for t in task_names if t.strip()]
    cleaned = [t for t in cleaned if t]
    if not cleaned:
        return []
    start = next_task_order(project_id)
    payload = [{
        "project_id": project_id,
        "task_name": task,
        "task_order": start + idx,
        "status": "pending",
        "updated_at": now_iso(),
    } for idx, task in enumerate(cleaned)]
    return sb_rows(supabase.table("crudo_project_tasks").insert(payload).execute())

def set_crudo_task_status(task_id: str, status: str):
    return (
        supabase.table("crudo_project_tasks")
        .update({
            "status": status,
            "completed_at": now_iso() if status == "completed" else None,
            "updated_at": now_iso(),
        })
        .eq("id", task_id)
        .execute()
    )

def complete_crudo_project(project_id: str):
    return (
        supabase.table("crudo_projects")
        .update({
            "status": "completed",
            "completed_at": now_iso(),
            "updated_at": now_iso(),
        })
        .eq("id", project_id)
        .execute()
    )

def parse_punch_list(raw: str) -> List[str]:
    raw = (raw or "").strip()
    if not raw:
        return []
    if "\n" in raw:
        parts = raw.splitlines()
    elif ";" in raw:
        parts = raw.split(";")
    else:
        parts = raw.split(",")
    return [p.strip() for p in parts if p.strip()]

def project_progress(tasks: List[Dict[str, Any]]) -> Tuple[int, int, int]:
    total = len(tasks)
    done = sum(1 for t in tasks if t.get("status") == "completed")
    pct = round((done / total) * 100) if total else 0
    return done, total, pct



def parse_duration_minutes(raw: str) -> Optional[int]:
    """Parse friendly duration input such as 15, 15m, 1h, or 1h 10m."""
    text = (raw or "").strip().lower()
    if not text:
        return None
    if text.isdigit():
        return int(text)

    hours_match = re.search(r"(\d+(?:\.\d+)?)\s*(?:h|hr|hrs|hour|hours)", text)
    minutes_match = re.search(r"(\d+(?:\.\d+)?)\s*(?:m|min|mins|minute|minutes)", text)
    if not hours_match and not minutes_match:
        return None

    hours = float(hours_match.group(1)) if hours_match else 0.0
    minutes = float(minutes_match.group(1)) if minutes_match else 0.0
    return max(0, round(hours * 60 + minutes))


def completed_at_dt(task: Dict[str, Any]) -> Optional[datetime]:
    raw = task.get("completed_at")
    if not raw:
        return None
    try:
        return datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None


def get_task_labor_minutes(project_id: str) -> Dict[str, int]:
    """Read existing Metiche observations without changing Metiche data."""
    rows = sb_rows(
        supabase.table("crudo_labor_entries")
        .select("task_id,actual_minutes")
        .eq("project_id", project_id)
        .execute()
    )
    totals: Dict[str, int] = {}
    for row in rows:
        task_id = row.get("task_id")
        if not task_id:
            continue
        totals[task_id] = totals.get(task_id, 0) + int(row.get("actual_minutes") or 0)
    return totals


def suggest_task_minutes(task: Dict[str, Any], previous_task: Optional[Dict[str, Any]],
                         labor_by_task: Dict[str, int]) -> Tuple[Optional[int], str, bool]:
    """Return (suggested_minutes, explanation, looks_weird)."""
    labor_minutes = labor_by_task.get(task.get("id"), 0)
    if labor_minutes > 0:
        return labor_minutes, "Metiche activity captured for this task", False

    current_done = completed_at_dt(task)
    previous_done = completed_at_dt(previous_task) if previous_task else None
    if current_done and previous_done:
        gap_minutes = max(0, round((current_done - previous_done).total_seconds() / 60))
        gap_minutes = max(1, gap_minutes)
        weird = current_done.date() != previous_done.date() or gap_minutes > 240
        return gap_minutes, "time between this completion and the previous task completion", weird

    return None, "not enough timing evidence for an automatic estimate", True


def save_task_actual_minutes(task_id: str, minutes: int):
    return (
        supabase.table("crudo_project_tasks")
        .update({"actual_minutes": int(minutes), "updated_at": now_iso()})
        .eq("id", task_id)
        .execute()
    )


def format_minutes(minutes: int) -> str:
    minutes = int(minutes or 0)
    hours, mins = divmod(minutes, 60)
    if hours and mins:
        return f"{hours}h {mins}m"
    if hours:
        return f"{hours}h"
    return f"{mins}m"


async def review_project_task_times(ctx: commands.Context, bot: commands.Bot,
                                    project: Dict[str, Any], customer_name: str,
                                    review_all: bool = False) -> None:
    tasks = [
        t for t in get_crudo_project_tasks(project["id"])
        if t.get("status") == "completed" and t.get("completed_at")
    ]
    tasks.sort(key=lambda t: completed_at_dt(t) or datetime.min)

    if not tasks:
        await ctx.send("There are no completed punch-list tasks to time yet.")
        return

    targets = tasks if review_all else [t for t in tasks if t.get("actual_minutes") is None]
    if not targets:
        answer = await ask(
            ctx, bot,
            "Every completed task already has an actual time. Reply `review` to check/change them, or `done` to leave them alone."
        )
        if answer.strip().lower() != "review":
            return
        targets = tasks

    labor_by_task = get_task_labor_minutes(project["id"])
    await ctx.send(
        f"⏱️ **CRUDOBOT TIME REVIEW — {customer_name} — {project.get('project_name')}**\n"
        "Crudobot will suggest a time from the evidence it has. You choose what gets saved."
    )

    for task in targets:
        idx = tasks.index(task)
        previous_task = tasks[idx - 1] if idx > 0 else None
        suggestion, reason, weird = suggest_task_minutes(task, previous_task, labor_by_task)
        existing = task.get("actual_minutes")

        lines = [f"**{task.get('task_name') or 'Untitled task'}**"]
        if existing is not None:
            lines.append(f"Currently saved: **{format_minutes(int(existing or 0))}**")
        if suggestion is not None:
            prefix = "⚠️ Timestamp estimate" if weird else "Suggested time"
            lines.append(f"{prefix}: **{format_minutes(suggestion)}**")
            lines.append(f"Based on: {reason}.")
            if weird:
                lines.append("That gap may include a break, distraction, or late check-off.")
            lines.append("Reply `keep` to save the suggestion, enter a time like `15m` or `1h 10m`, or `skip`.")
        else:
            lines.append("I don't have a trustworthy automatic estimate for this one.")
            lines.append("Enter a time like `15m` or `1h 10m`, or reply `skip`.")

        answer = await ask(ctx, bot, "\n".join(lines))
        normalized = answer.strip().lower()
        if normalized in {"skip", "s", "later"}:
            continue
        if normalized in {"keep", "k", "yes", "y"} and suggestion is not None:
            minutes = suggestion
        else:
            minutes = parse_duration_minutes(answer)
            if minutes is None:
                await ctx.send("I couldn't read that duration, so I left this task unchanged.")
                continue

        save_task_actual_minutes(task["id"], minutes)
        task["actual_minutes"] = minutes
        await ctx.send(f"✅ Saved **{format_minutes(minutes)}** for {task.get('task_name')}.")

    refreshed = get_crudo_project_tasks(project["id"])
    completed = [t for t in refreshed if t.get("status") == "completed"]
    captured = [t for t in completed if t.get("actual_minutes") is not None]
    total_minutes = sum(int(t.get("actual_minutes") or 0) for t in captured)
    await ctx.send(
        f"⏱️ Time review saved. {len(captured)}/{len(completed)} completed tasks have actual time. "
        f"Captured total: **{format_minutes(total_minutes)}**."
    )

def format_live_project(project: Dict[str, Any], customer_name: str, tasks: List[Dict[str, Any]]) -> str:
    done, total, pct = project_progress(tasks)
    lines = [
        f"🔥 {project.get('project_name') or 'Untitled project'}",
        f"Customer: {customer_name}",
        f"Progress: {done}/{total} — {pct}%",
        "",
    ]
    if not tasks:
        lines.append("No punch-list items yet.")
    else:
        for idx, task in enumerate(tasks, start=1):
            icon = "✅" if task.get("status") == "completed" else "⬜"
            lines.append(f"{idx}. {icon} {task.get('task_name', 'Untitled task')}")
    return "\n".join(lines)

def create_chisme_contact(name: str) -> Dict[str, Any]:
    response = supabase.table("chisme_contacts").insert({
        "name": name.strip(),
    }).execute()
    rows = sb_rows(response)
    if not rows:
        raise RuntimeError("Supabase did not return the new Chisme customer.")
    return rows[0]


async def choose_contact(ctx: commands.Context, bot: commands.Bot, query: str) -> Optional[Dict[str, Any]]:
    matches = find_chisme_contacts(query)
    if not matches:
        close = await asyncio.to_thread(find_chisme_contacts_by_leading_words, query)
        if close:
            lines = [f"I couldn't find a Chisme customer matching `{query}`, but I found:"]
            for idx, row in enumerate(close, start=1):
                detail = row.get("phone") or row.get("email") or ""
                lines.append(f"{idx}. {row.get('name')} {('— ' + detail) if detail else ''}")
            create_choice = len(close) + 1
            lines.append(f"{create_choice}. Create `{query}` as a new customer")
            await ctx.send("\n".join(lines))
            reply = await ask(ctx, bot, "Reply with the number.")
            if not reply.isdigit() or not (1 <= int(reply) <= create_choice):
                await ctx.send("I couldn't match that selection.")
                return None
            if int(reply) < create_choice:
                return close[int(reply) - 1]
            customer = await asyncio.to_thread(create_chisme_contact, query)
            await ctx.send(f"📇 Created Chisme customer card for `{customer.get('name') or query}`.")
            return customer
        reply = await ask(
            ctx,
            bot,
            f"I couldn't find a Chisme customer matching `{query}`.\n"
            f"Create `{query}` as a new customer? Reply `yes` or `no`."
        )
        if reply.strip().lower() not in {"yes", "y"}:
            await ctx.send("Okay — no customer created.")
            return None
        customer = create_chisme_contact(query)
        await ctx.send(f"📇 Created Chisme customer card for `{customer.get('name') or query}`.")
        return customer
    if len(matches) == 1:
        return matches[0]
    lines = ["I found more than one customer. Which one?"]
    for idx, row in enumerate(matches, start=1):
        detail = row.get("phone") or row.get("email") or ""
        lines.append(f"{idx}. {row.get('name')} {('— ' + detail) if detail else ''}")
    await ctx.send("\n".join(lines))
    reply = await ask(ctx, bot, "Reply with the number.")
    if not reply.isdigit() or not (1 <= int(reply) <= len(matches)):
        await ctx.send("I couldn't match that selection.")
        return None
    return matches[int(reply) - 1]

async def project_workspace(ctx: commands.Context, bot: commands.Bot, customer: Dict[str, Any], project: Dict[str, Any]) -> None:
    while True:
        tasks = get_crudo_project_tasks(project["id"])
        await ctx.send(format_live_project(project, customer.get("name", "Unknown customer"), tasks)[:1900])
        choice = await ask(
            ctx, bot,
            "What do you want to do?\n"
            "1. Add punch-list items\n"
            "2. Mark something complete\n"
            "3. Reopen something\n"
            "4. Start closeout\n"
            "5. Exit\n"
            "Reply with 1–5."
        )

        if choice == "1":
            raw = await ask(ctx, bot, "What's left to do? Send one item, or paste several separated by commas, semicolons, or new lines.")
            added = create_crudo_tasks(project["id"], parse_punch_list(raw))
            await ctx.send(f"Added {len(added)} punch-list item{'s' if len(added) != 1 else ''}.")
        elif choice == "2":
            pending = [t for t in tasks if t.get("status") != "completed"]
            if not pending:
                await ctx.send("Everything on this punch list is already complete.")
                continue
            await ctx.send("\n".join(["Which item is done?"] + [f"{i}. {t.get('task_name')}" for i, t in enumerate(pending, 1)]))
            reply = await ask(ctx, bot, "Reply with the number.")
            if reply.isdigit() and 1 <= int(reply) <= len(pending):
                task = pending[int(reply) - 1]
                set_crudo_task_status(task["id"], "completed")
                await ctx.send(f"✅ Done: {task.get('task_name')}")
            else:
                await ctx.send("I couldn't match that punch-list item.")
        elif choice == "3":
            completed = [t for t in tasks if t.get("status") == "completed"]
            if not completed:
                await ctx.send("There aren't any completed items to reopen.")
                continue
            await ctx.send("\n".join(["Which item needs to be reopened?"] + [f"{i}. {t.get('task_name')}" for i, t in enumerate(completed, 1)]))
            reply = await ask(ctx, bot, "Reply with the number.")
            if reply.isdigit() and 1 <= int(reply) <= len(completed):
                task = completed[int(reply) - 1]
                set_crudo_task_status(task["id"], "pending")
                await ctx.send(f"⬜ Reopened: {task.get('task_name')}")
            else:
                await ctx.send("I couldn't match that punch-list item.")
        elif choice == "4":
            remaining = [t for t in tasks if t.get("status") != "completed"]
            if remaining:
                await ctx.send(
                    f"⚠️ There are still {len(remaining)} unfinished punch-list item(s). "
                    "Finish or reopen the work before closeout."
                )
                continue
            await review_project_task_times(
                ctx, bot, project, customer.get("name", "Unknown customer")
            )
            mark_project_ready_for_closeout(project["id"])
            project = sb_rows(
                supabase.table("crudo_projects").select("*").eq("id", project["id"]).limit(1).execute()
            )[0]
            status = project.get("closeout_status") or "ready"
            if status == "ready":
                await ctx.send(
                    f"🟡 {project.get('project_name')} is **READY FOR CLOSEOUT**. "
                    "Field work is complete; the project is not closed yet."
                )
            else:
                await ctx.send(
                    f"🟡 {project.get('project_name')} is already in closeout "
                    f"({status.replace('_', ' ')}). Picking up where you left off."
                )
            await closeout_workspace(ctx, bot, customer, project)
            return
        elif choice == "5":
            return
        else:
            await ctx.send("Reply with a number from 1–5.")


# ---------- CRUDOBOT CLOSEOUT + MANUAL MATERIALS ----------

def get_crudo_project_customer(project: Dict[str, Any]) -> Dict[str, Any]:
    rows = sb_rows(
        supabase.table("chisme_contacts")
        .select("id,name,phone,email,address,next_action,next_contact_date,next_followup_date,chisme_summary")
        .eq("id", project["contact_id"])
        .limit(1)
        .execute()
    )
    return rows[0] if rows else {"id": project["contact_id"], "name": "Unknown customer"}


def project_job_cost_snapshot(project_id: str) -> Dict[str, Any]:
    project_rows = sb_rows(
        supabase.table("crudo_projects").select("*").eq("id", project_id).limit(1).execute()
    )
    if not project_rows:
        raise RuntimeError("Crudobot project not found.")
    project = project_rows[0]

    tasks = get_crudo_project_tasks(project_id)
    labor = sb_rows(
        supabase.table("crudo_labor_entries").select("*").eq("project_id", project_id).execute()
    )
    transactions = sb_rows(
        supabase.table("crudo_material_transactions").select("*").eq("project_id", project_id).execute()
    )

    purchases = sum(
        abs(money(r.get("total")))
        for r in transactions
        if str(r.get("transaction_type") or "").lower() == "purchase"
    )
    returns = sum(
        abs(money(r.get("total")))
        for r in transactions
        if str(r.get("transaction_type") or "").lower() == "return"
    )
    # Crudobot owns the finalized task durations. Metiche labor rows remain raw observations.
    labor_minutes = sum(
        int(t.get("actual_minutes") or 0)
        for t in tasks
        if t.get("status") == "completed" and t.get("actual_minutes") is not None
    )
    done, total, pct = project_progress(tasks)

    return {
        "project": project,
        "tasks": tasks,
        "done": done,
        "total": total,
        "pct": pct,
        "labor": labor,
        "labor_minutes": labor_minutes,
        "transactions": transactions,
        "purchases": purchases,
        "returns": returns,
        "net_materials": purchases - returns,
    }


def save_manual_material(project: Dict[str, Any], item_name: str, qty: float, total_cost: float,
                         unit: str = "each", vendor: str = "manual entry",
                         transaction_type: str = "purchase") -> Tuple[Dict[str, Any], Dict[str, Any]]:
    transaction_type = "return" if transaction_type == "return" else "purchase"
    qty = abs(float(qty or 0))
    total_cost = abs(float(total_cost or 0))
    if qty <= 0:
        raise ValueError("Quantity must be greater than zero.")

    tx_rows = sb_rows(
        supabase.table("crudo_material_transactions").insert({
            "project_id": project["id"],
            "transaction_type": transaction_type,
            "vendor": vendor or "manual entry",
            "transaction_date": local_today().isoformat(),
            "subtotal": total_cost,
            "tax": 0,
            "total": total_cost,
            "source": "manual_entry",
            "notes": "Manual material entry",
            "updated_at": now_iso(),
        }).execute()
    )
    if not tx_rows:
        raise RuntimeError("Manual material transaction insert returned no row.")
    tx = tx_rows[0]

    item_rows = sb_rows(
        supabase.table("crudo_material_transaction_items").insert({
            "transaction_id": tx["id"],
            "project_id": project["id"],
            "project_material_id": None,
            "sku": None,
            "item_name": item_name.strip(),
            "quantity": qty,
            "unit": unit or "each",
            "unit_price": round(total_cost / qty, 2) if qty else 0,
            "line_total": total_cost,
            "category": "manual",
        }).execute()
    )
    return tx, (item_rows[0] if item_rows else {})


def mark_project_ready_for_closeout(project_id: str):
    """Start closeout at "ready"; a job already in closeout or closed is left untouched."""
    return (
        supabase.table("crudo_projects")
        .update({
            "status": "closeout",
            "closeout_status": "ready",
            "updated_at": now_iso(),
        })
        .eq("id", project_id)
        .eq("closeout_status", "open")
        .neq("status", "completed")
        .execute()
    )


def closeout_payment_status(amount_collected: Any, invoice_amount: Any) -> str:
    """`paid` only once an invoice is recorded and the money collected covers it; else `payment_pending`."""
    if amount_collected is None or invoice_amount is None:
        return "payment_pending"
    return "paid" if money(amount_collected) >= money(invoice_amount) else "payment_pending"


def _payment_fields(amount_collected: Any, invoice_amount: Any, paid_at: Any) -> Dict[str, Any]:
    status = closeout_payment_status(amount_collected, invoice_amount)
    if status == "paid":
        return {"closeout_status": status, "paid_at": paid_at or now_iso()}
    return {"closeout_status": status, "paid_at": None}


def _where_unchanged(query: Any, column: str, value: Any) -> Any:
    return query.is_(column, "null") if value is None else query.eq(column, value)


def _save_payment_fields(project: Dict[str, Any], build_payload: Callable[[Dict[str, Any]], Dict[str, Any]],
                         attempts: int = 3) -> Dict[str, Any]:
    """Writes `build_payload(row)` only while the row's collected and invoice amounts are the ones it read.

    A payment or invoice recorded at the same time from another closeout makes it re-read the row and
    build the payload again, so neither is overwritten and the status matches the amounts. Returns the
    saved row."""
    row = project
    for _ in range(attempts):
        query = supabase.table("crudo_projects").update(build_payload(row)).eq("id", project["id"])
        query = _where_unchanged(query, "amount_collected", row.get("amount_collected"))
        query = _where_unchanged(query, "invoice_amount", row.get("invoice_amount"))
        saved = sb_rows(query.execute())
        if saved:
            return saved[0]
        fresh = sb_rows(
            supabase.table("crudo_projects").select("*").eq("id", project["id"]).limit(1).execute()
        )
        if not fresh:
            raise RuntimeError("Crudobot project not found.")
        row = fresh[0]
    raise RuntimeError("The project's payment changed while saving; check the totals and try again.")


def save_invoice_sent(project: Dict[str, Any], invoice_amount: float) -> Dict[str, Any]:
    def build(row: Dict[str, Any]) -> Dict[str, Any]:
        payload: Dict[str, Any] = {
            "invoice_amount": float(invoice_amount),
            "invoice_sent_at": now_iso(),
            "updated_at": now_iso(),
        }
        payload.update(_payment_fields(row.get("amount_collected"), invoice_amount, row.get("paid_at")))
        return payload

    return _save_payment_fields(project, build)


def save_payment(project: Dict[str, Any], amount: float) -> Dict[str, Any]:
    """Adds one payment to what was already collected (bug #373) and returns the saved row."""
    def build(row: Dict[str, Any]) -> Dict[str, Any]:
        total = round(money(row.get("amount_collected") or 0) + float(amount), 2)
        payload: Dict[str, Any] = {"amount_collected": total, "updated_at": now_iso()}
        payload.update(_payment_fields(total, row.get("invoice_amount"), row.get("paid_at")))
        return payload

    return _save_payment_fields(project, build)


def save_customer_followup(project: Dict[str, Any], notes: str) -> None:
    supabase.table("crudo_projects").update({
        "customer_followup_at": now_iso(),
        "customer_followup_notes": notes.strip(),
        "updated_at": now_iso(),
    }).eq("id", project["id"]).execute()


def save_future_customer_followup(contact_id: str, note: str, followup_date: Optional[str] = None,
                                  created_by: Optional[str] = None, project_name: str = "") -> None:
    """Hand a closeout follow-up to Chisme: next action and date on the card, the text as a dated note.

    Never touches chisme_summary; that is Chismebot's synthesized history of the customer."""
    text = note.strip()
    payload: Dict[str, Any] = {"next_action": text, "updated_at": now_iso()}
    if followup_date:
        payload["next_followup_date"] = followup_date
        payload["next_contact_date"] = followup_date
    supabase.table("chisme_contacts").update(payload).eq("id", contact_id).execute()

    source = f"Crudobot closeout ({project_name})" if project_name else "Crudobot closeout"
    when = f" Follow up {followup_date}." if followup_date else ""
    insert_contact_note(contact_id, f"{source} follow-up: {text}{when}",
                        created_by=created_by, note_type="crudo_followup")


def close_crudo_project(project_id: str, closeout_notes: str = ""):
    return (
        supabase.table("crudo_projects")
        .update({
            "status": "completed",
            "closeout_status": "completed",
            "closeout_notes": closeout_notes.strip() or None,
            "completed_at": now_iso(),
            "updated_at": now_iso(),
        })
        .eq("id", project_id)
        .execute()
    )


def release_from_oven(contact_id: str, closed_project_id: str) -> Tuple[bool, List[Dict[str, Any]]]:
    """Takes a customer out of the Oven (chisme_active) when their last open Crudo job closes.

    Returns (removed, still_open): removed is True when Oven rows were deleted; still_open lists
    the customer's other projects that are not completed, in which case nothing is deleted.
    """
    still_open = [p for p in list_crudo_projects(contact_id) if p.get("id") != closed_project_id]
    if still_open:
        return False, still_open
    deleted = sb_rows(
        supabase.table("chisme_active").delete().eq("contact_id", contact_id).execute()
    )
    return bool(deleted), []


def format_closeout_snapshot(snapshot: Dict[str, Any], customer_name: str) -> str:
    project = snapshot["project"]
    labor_minutes = snapshot["labor_minutes"]
    hours, minutes = divmod(labor_minutes, 60)
    labor_label = f"{hours}h {minutes}m" if hours else f"{minutes}m"
    invoice = project.get("invoice_amount")
    collected = project.get("amount_collected")
    return "\n".join([
        f"🟡 **CRUDOBOT CLOSEOUT — {customer_name} — {project.get('project_name')}**",
        f"Punch list: {snapshot['done']}/{snapshot['total']} — {snapshot['pct']}%",
        f"Actual labor captured: {labor_label}",
        f"Material purchases: ${snapshot['purchases']:,.2f}",
        f"Returns: -${snapshot['returns']:,.2f}",
        f"Net purchased materials: ${snapshot['net_materials']:,.2f}",
        f"Contract amount: ${money(project.get('contract_amount')):,.2f}",
        f"Invoice: {'not sent' if not project.get('invoice_sent_at') else '$' + format(money(invoice), ',.2f') + ' sent'}",
        f"Collected: {'not recorded' if collected is None else '$' + format(money(collected), ',.2f')}",
        f"Customer follow-up: {'done' if project.get('customer_followup_at') else 'not done'}",
    ])


async def closeout_workspace(ctx: commands.Context, bot: commands.Bot,
                             customer: Dict[str, Any], project: Dict[str, Any]) -> None:
    while True:
        snapshot = project_job_cost_snapshot(project["id"])
        project = snapshot["project"]
        await ctx.send(format_closeout_snapshot(snapshot, customer.get("name", "Unknown customer"))[:1900])

        choice = await ask(
            ctx, bot,
            "Closeout:\n"
            "1. Add material purchase/return\n"
            "2. Record invoice sent\n"
            "3. Record payment\n"
            "4. Record customer follow-up\n"
            "5. Capture future customer opportunity/follow-up\n"
            "6. Close project\n"
            "7. Exit\n"
            "Reply with 1–7."
        )

        if choice == "1":
            item = await ask(ctx, bot, "What material? Example: `paper`")
            qty_text = await ask(ctx, bot, "How many? Example: `1`")
            cost_text = await ask(ctx, bot, "Total amount paid/returned? Example: `5`")
            kind = (await ask(ctx, bot, "Purchase or return? Reply `purchase` or `return`.")).strip().lower()
            try:
                qty = number(qty_text)
                cost = money(cost_text)
                if qty <= 0:
                    raise ValueError("Quantity must be greater than zero.")
                save_manual_material(project, item, qty, cost, transaction_type=kind)
                await ctx.send(f"✅ Saved {kind if kind == 'return' else 'purchase'}: {item} · qty {qty:g} · ${cost:,.2f}")
            except Exception as exc:
                await ctx.send(f"Could not save material: `{type(exc).__name__}: {exc}`")

        elif choice == "2":
            default_amount = money(project.get("contract_amount"))
            amount = await ask_until_valid(
                ctx, bot,
                f"What amount was invoiced? Contract amount is ${default_amount:,.2f}. "
                "Reply with the invoice amount, or `back` for the menu.",
                parse_money_input,
                MONEY_RETRY_HINT,
            )
            if amount is None:
                await ctx.send("No invoice saved.")
                continue
            try:
                await asyncio.to_thread(save_invoice_sent, project, amount)
            except Exception as exc:
                await ctx.send(f"Could not save the invoice: `{type(exc).__name__}: {exc}`")
                continue
            await ctx.send(f"📨 Invoice recorded as sent for ${amount:,.2f}.")

        elif choice == "3":
            amount = await ask_until_valid(
                ctx, bot,
                "How much came in with this payment? It adds to what was already collected. "
                "Reply with the amount, or `back` for the menu.",
                parse_money_input,
                MONEY_RETRY_HINT,
            )
            if amount is None:
                await ctx.send("No payment saved.")
                continue
            try:
                saved = await asyncio.to_thread(save_payment, project, amount)
            except Exception as exc:
                # The update may have landed before the error; the snapshot the menu shows next has the real total.
                await ctx.send(
                    f"Could not confirm the payment: `{type(exc).__name__}: {exc}`. "
                    "It may already be saved: check **Collected** in the summary below before you record it again."
                )
                continue
            total = money(saved.get("amount_collected"))
            invoice = saved.get("invoice_amount")
            if invoice is None:
                balance = "No invoice recorded yet, so it stays payment pending."
            elif saved.get("closeout_status") == "paid":
                balance = f"Invoice of ${money(invoice):,.2f} is covered: job marked paid."
            else:
                balance = f"${money(invoice) - total:,.2f} still owed on the ${money(invoice):,.2f} invoice."
            await ctx.send(f"💵 Payment recorded: ${amount:,.2f}. Collected so far: ${total:,.2f}. {balance}")

        elif choice == "4":
            notes = await ask(ctx, bot, "What happened in the customer follow-up?")
            if notes.strip():
                save_customer_followup(project, notes)
                await ctx.send("📞 Customer follow-up saved.")
            else:
                await ctx.send("No follow-up saved.")

        elif choice == "5":
            note = await ask(
                ctx, bot,
                "What future work or follow-up should Chisme remember? "
                "Example: `Possible second origami chair for Christmas family visit`"
            )
            if not note.strip():
                await ctx.send("No follow-up saved.")
                continue
            # "" means `skip`: save the follow-up with no date. None means `back` or too many bad dates.
            followup_date = await ask_until_valid(
                ctx, bot,
                "Follow-up date? Use YYYY-MM-DD, or reply `skip` if you don't want to set one yet.",
                lambda text: "" if text.strip().lower() == "skip" else parse_followup_date(text),
                "I couldn't read that date. Use `YYYY-MM-DD` (like `2031-02-01`), `skip`, or `back`.",
            )
            if followup_date is None:
                await ctx.send("No follow-up saved.")
                continue
            try:
                await asyncio.to_thread(
                    save_future_customer_followup, project["contact_id"], note, followup_date or None,
                    str(ctx.author), project.get("project_name") or "",
                )
            except Exception as exc:
                await ctx.send(f"Could not send that to Chisme: `{type(exc).__name__}: {exc}`")
                continue
            await ctx.send("🗣️ Sent that future customer follow-up back to Chisme.")

        elif choice == "6":
            snapshot = project_job_cost_snapshot(project["id"])
            project = snapshot["project"]
            missing = []
            if snapshot["pct"] < 100:
                missing.append("punch list is not 100%")
            if not project.get("invoice_sent_at"):
                missing.append("invoice has not been recorded as sent")
            if project.get("amount_collected") is None:
                missing.append("payment has not been recorded")
            if not project.get("customer_followup_at"):
                missing.append("customer follow-up has not been recorded")

            if missing:
                await ctx.send("⚠️ Not ready to close:\n- " + "\n- ".join(missing))
                continue

            notes = await ask(ctx, bot, "Final closeout note? Reply `skip` if none.")
            was_completed = project.get("status") == "completed"
            try:
                if not was_completed:
                    # Re-closing a finished job must not rewrite completed_at or erase closeout_notes.
                    close_crudo_project(project["id"], "" if notes.lower() == "skip" else notes)
            except Exception as exc:
                await ctx.send(f"Could not close the project: `{type(exc).__name__}: {exc}`")
                continue

            customer_name = customer.get("name", "Unknown customer")
            try:
                if was_completed:
                    # Re-closing a finished job closes nothing new; a current Oven row is unrelated.
                    removed, still_open = False, []
                else:
                    removed, still_open = await asyncio.to_thread(
                        release_from_oven, project["contact_id"], project["id"]
                    )
            except Exception as exc:
                oven_line = (
                    f"⚠️ I couldn't take {customer_name} out of the Oven "
                    f"(`{type(exc).__name__}: {exc}`). Use `!cremove {customer_name}` in Chismebot."
                )
            else:
                if still_open:
                    shown = [str(p.get("project_name") or "unnamed job")[:60] for p in still_open[:5]]
                    names = ", ".join(shown)
                    if len(still_open) > len(shown):
                        names += f", and {len(still_open) - len(shown)} more"
                    oven_line = (
                        f"Oven removal skipped for {customer_name}: still {len(still_open)} open "
                        f"job{'s' if len(still_open) != 1 else ''} ({names})."
                    )
                elif was_completed:
                    oven_line = f"This job was already closed, so I left {customer_name}'s Oven spot alone."
                elif removed:
                    oven_line = f"🔥➡️ {customer_name} left the Oven."
                else:
                    oven_line = f"{customer_name} wasn't in the Oven, so nothing to take out."

            await ctx.send(
                f"✅ **{project.get('project_name')} CLOSED.**\n"
                f"{oven_line}\n"
                "Its project, labor, material, invoice, payment, and closeout history remain in Crudobot."
            )
            return

        elif choice == "7":
            return
        else:
            await ctx.send("Reply with a number from 1–7.")


# ---------- REPORT NORMALIZATION ----------

def report_title(report: Dict[str, Any]) -> str:
    return (
        report.get("job_name")
        or report.get("title")
        or report.get("job_id")
        or "Untitled job"
    )


def report_type(report: Dict[str, Any]) -> str:
    return (
        report.get("job_type")
        or report.get("scope_type")
        or report.get("category")
        or "uncategorized"
    )


def report_quantity(report: Dict[str, Any]) -> float:
    return number(report.get("quantity") or report.get("sqft") or report.get("units") or 0)


def report_unit(report: Dict[str, Any]) -> str:
    return str(report.get("unit") or ("sqft" if report.get("sqft") else "unit")).lower()


def report_revenue(report: Dict[str, Any]) -> float:
    return money(report.get("revenue") or report.get("price") or report.get("amount_charged") or 0)


def report_labor_hours(report: Dict[str, Any]) -> float:
    return number(report.get("labor_hours") or report.get("hours") or 0)


def report_materials_cost(report: Dict[str, Any]) -> float:
    return money(report.get("materials_cost") or report.get("material_cost") or report.get("materials") or 0)


def report_total_cost(report: Dict[str, Any]) -> float:
    explicit = money(report.get("total_cost") or report.get("cost") or 0)
    if explicit:
        return explicit
    labor_cost = money(report.get("labor_cost") or 0)
    return labor_cost + report_materials_cost(report)


def report_profit(report: Dict[str, Any]) -> float:
    explicit = report.get("profit")
    if explicit is not None:
        return money(explicit)
    return report_revenue(report) - report_total_cost(report)


def report_search_text(report: Dict[str, Any]) -> str:
    fields = [
        report.get("job_id", ""),
        report.get("job_name", ""),
        report.get("job_type", ""),
        report.get("scope", ""),
        report.get("description", ""),
        report.get("notes", ""),
        " ".join(report.get("tags", []) or []),
    ]
    return " ".join(str(x) for x in fields).lower()


def find_reports(query: str, reports: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    q = query.strip().lower()

    if not q:
        return reports

    if q.isdigit():
        idx = int(q) - 1
        if 0 <= idx < len(reports):
            return [reports[idx]]

    words = [w for w in re.findall(r"[a-zA-Z0-9]+", q) if len(w) > 1]

    scored = []
    for report in reports:
        haystack = report_search_text(report)
        score = sum(1 for w in words if w in haystack)
        if score:
            scored.append((score, report))

    scored.sort(key=lambda x: x[0], reverse=True)
    return [r for _, r in scored]


def comparable_reports(job_type_query: str, unit: str, reports: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    q_words = {w for w in re.findall(r"[a-zA-Z0-9]+", job_type_query.lower()) if len(w) > 2}
    unit = unit.lower().strip()

    matches = []
    for report in reports:
        haystack = report_search_text(report)
        type_words = {w for w in re.findall(r"[a-zA-Z0-9]+", haystack) if len(w) > 2}
        word_overlap = len(q_words & type_words)
        unit_match = report_unit(report) == unit
        qty = report_quantity(report)

        if qty > 0 and (word_overlap or unit_match):
            score = word_overlap + (2 if unit_match else 0)
            matches.append((score, report))

    matches.sort(key=lambda x: x[0], reverse=True)
    return [r for _, r in matches]


# ---------- FORMATTERS ----------

def format_report(report: Dict[str, Any]) -> str:
    title = report_title(report)
    job_type = report_type(report)
    qty = report_quantity(report)
    unit = report_unit(report)
    revenue = report_revenue(report)
    materials = report_materials_cost(report)
    labor_hours = report_labor_hours(report)
    total_cost = report_total_cost(report)
    profit = report_profit(report)

    lines = [
        f"🧾 {title}",
        f"{crudo_phrase()}",
        "",
        f"Job type: {job_type}",
    ]

    if qty:
        lines.append(f"Quantity: {qty:g} {unit}")

    if revenue:
        lines.append(f"Revenue: ${revenue:,.2f}")

    if total_cost:
        lines.append(f"Total cost: ${total_cost:,.2f}")

    if materials:
        lines.append(f"Materials: ${materials:,.2f}")

    if labor_hours:
        lines.append(f"Labor hours: {labor_hours:g}")

    if revenue or total_cost:
        lines.append(f"Profit: ${profit:,.2f}")

    notes = report.get("notes") or report.get("narrative") or report.get("description")
    if notes:
        lines.extend(["", "Notes:", short(str(notes), 500)])

    return "\n".join(lines)


def average(values: List[float]) -> float:
    values = [v for v in values if v is not None]
    return sum(values) / len(values) if values else 0.0


def range_label(values: List[float], suffix: str = "") -> str:
    values = [v for v in values if v is not None]
    if not values:
        return "not enough data"
    return f"{min(values):.2f}{suffix}–{max(values):.2f}{suffix}"


def format_estimate_basis(job_type: str, quantity: float, unit: str, matches: List[Dict[str, Any]]) -> str:
    usable = [r for r in matches if report_quantity(r) > 0]

    if not usable:
        return (
            f"🧮 Crudobot estimate support\n"
            f"{crudo_phrase()}\n\n"
            f"I do not have enough formatted actuals for `{job_type}` by `{unit}` yet.\n"
            f"Add job costing reports with quantity/unit/labor/materials/revenue, then I can extrapolate."
        )

    labor_per_unit = [
        report_labor_hours(r) / report_quantity(r)
        for r in usable
        if report_labor_hours(r) and report_quantity(r)
    ]

    materials_per_unit = [
        report_materials_cost(r) / report_quantity(r)
        for r in usable
        if report_materials_cost(r) and report_quantity(r)
    ]

    cost_per_unit = [
        report_total_cost(r) / report_quantity(r)
        for r in usable
        if report_total_cost(r) and report_quantity(r)
    ]

    revenue_per_unit = [
        report_revenue(r) / report_quantity(r)
        for r in usable
        if report_revenue(r) and report_quantity(r)
    ]

    avg_labor = average(labor_per_unit)
    avg_materials = average(materials_per_unit)
    avg_cost = average(cost_per_unit)
    avg_revenue = average(revenue_per_unit)

    lines = [
        "🧮 Crudobot estimate support",
        f"{crudo_phrase()}",
        "",
        f"Estimate type: {job_type}",
        f"Quantity: {quantity:g} {unit}",
        f"Comparable reports found: {len(usable)}",
        "",
        "Actuals basis:",
        f"- Labor per {unit}: {range_label(labor_per_unit, 'h')}",
        f"- Materials per {unit}: ${range_label(materials_per_unit)}",
        f"- Total cost per {unit}: ${range_label(cost_per_unit)}",
        f"- Revenue per {unit}: ${range_label(revenue_per_unit)}",
        "",
        "Extrapolated from actuals:",
    ]

    if avg_labor:
        lines.append(f"- Labor: ~{avg_labor * quantity:.2f} hours")
    if avg_materials:
        lines.append(f"- Materials: ~${avg_materials * quantity:,.2f}")
    if avg_cost:
        lines.append(f"- Total cost basis: ~${avg_cost * quantity:,.2f}")
    if avg_revenue:
        lines.append(f"- Past charged basis: ~${avg_revenue * quantity:,.2f}")

    lines.extend(["", "Closest reports:"])
    for r in usable[:5]:
        lines.append(f"- {report_title(r)} ({report_type(r)})")

    return "\n".join(lines)


def grounded_theory_summary(reports: List[Dict[str, Any]], narratives: List[Dict[str, Any]]) -> str:
    # Simple non-LLM fallback that still returns useful grounded data.
    job_types: Dict[str, int] = {}
    repeated_words: Dict[str, int] = {}

    for r in reports:
        jt = report_type(r)
        job_types[jt] = job_types.get(jt, 0) + 1

    text_blob = " ".join([
        str(r.get("notes", "")) + " " + str(r.get("description", ""))
        for r in reports
    ] + [
        str(n.get("narrative", "")) + " " + str(n.get("notes", ""))
        for n in narratives
    ]).lower()

    stop = {"the", "and", "for", "with", "that", "this", "was", "were", "job", "work", "had", "but", "not", "you", "all", "out", "too"}
    for word in re.findall(r"[a-zA-Z]{4,}", text_blob):
        if word not in stop:
            repeated_words[word] = repeated_words.get(word, 0) + 1

    top_types = sorted(job_types.items(), key=lambda x: x[1], reverse=True)[:8]
    top_words = sorted(repeated_words.items(), key=lambda x: x[1], reverse=True)[:12]

    lines = [
        "📊 Crudobot grounded business report",
        crudo_phrase(),
        "",
        f"Job costing reports: {len(reports)}",
        f"Narrative entries: {len(narratives)}",
        "",
        "Most common job types:",
    ]

    if top_types:
        for jt, count in top_types:
            lines.append(f"- {jt}: {count}")
    else:
        lines.append("- not enough formatted job type data yet")

    lines.extend(["", "Repeated language / potential themes:"])
    if top_words:
        for word, count in top_words:
            lines.append(f"- {word}: {count}")
    else:
        lines.append("- not enough narrative text yet")

    return "\n".join(lines)


async def ask(ctx: commands.Context, bot: commands.Bot, prompt: str) -> str:
    await ctx.send(prompt)

    def check(m: discord.Message) -> bool:
        return (m.author.id == ctx.author.id) and (m.channel.id == ctx.channel.id)

    msg = await bot.wait_for("message", check=check)
    return msg.content.strip()


T = TypeVar("T")

MONEY_RETRY_HINT = "I couldn't read that amount. Send just the number, like `1250` or `$1,250.00`, or `back`."


async def ask_until_valid(ctx: commands.Context, bot: commands.Bot, prompt: str,
                          parse: Callable[[str], Optional[T]], retry_hint: str,
                          tries: int = 3) -> Optional[T]:
    """Asks until parse() accepts the reply; None on `back` or after `tries` bad replies."""
    reply = await ask(ctx, bot, prompt)
    for attempt in range(tries):
        if reply.strip().lower() == "back":
            return None
        value = parse(reply)
        if value is not None:
            return value
        if attempt == tries - 1:
            break
        reply = await ask(ctx, bot, retry_hint)
    return None


# ---------- CRUDOBOT COMMANDS ----------

def register_crudo(bot: commands.Bot) -> None:

    @bot.command(name="crudobot")
    async def crudobot_help(ctx: commands.Context) -> None:
        await ctx.send(
            "💰 CRUDOBOT COMMANDS\n\n"
            "`!crudoproject [customer]`\n"
            "Create/open a live project and manage its punch list.\n\n"
            "`!crudoclose [project/customer]`\n"
            "Open the project closeout workflow.\n\n"
            "`!crudotime [project/customer]`\n"
            "Review Crudobot's task-time estimates and save/correct actual minutes.\n\n"
            "`!crudoreceipt [project/customer]`\n"
            "Scan a purchase/return receipt (attach one PDF or photo), then reply SAVE or CANCEL in that channel within 10 min.\n\n"
            "`!crudomaterial [project/customer]`\n"
            "Manually add a material purchase or return.\n\n"
            "`!crudojc`\n"
            "List available job costing reports, pick one, and retrieve the report.\n\n"
            "`!crudoestimate`\n"
            "Ask Crudobot for estimate support using historical actuals.\n\n"
            "`!crudoreport`\n"
            "Generate a grounded business report from job costing + narrative data.\n\n"
            "`!crudo`\n"
            "Quick command list.\n\n"
        )

    @bot.group(name="crudo", invoke_without_command=True)
    async def crudo_group(ctx: commands.Context) -> None:
        await ctx.send(
            "Crudobot commands:\n"
            "- `!crudoproject [customer]` — create/open a live project + punch list\n"
            "- `!crudoreceipt [project/customer]` — scan a purchase/return receipt, then reply SAVE or CANCEL in that channel within 10 min\n"
            "- `!crudomaterial [project/customer]` — manually add a purchase/return\n"
            "- `!crudoclose [project/customer]` — project closeout workflow\n"
            "- `!crudotime [project/customer]` — review/correct completed task times\n"
             "- `!crudojc` — list and retrieve job costing reports\n"
            "- `!crudoestimate` — estimate support from historical actuals\n"
            "- `!crudoreport` — grounded business report from job costing + narrative data"
        )

    @bot.command(name="crudoproject")
    async def crudoproject(ctx: commands.Context, *, customer_query: str = "") -> None:
        if not require_supabase():
            await ctx.send("Crudobot live projects need the Supabase client configured.")
            return

        try:
            if not customer_query.strip():
                customer_query = await ask(ctx, bot, "💰 New/open project.\nWho is the customer?")

            customer = await choose_contact(ctx, bot, customer_query)
            if not customer:
                return

            projects = list_crudo_projects(customer["id"])
            if projects:
                if len(projects) == 1:
                    existing = projects[0]
                    reply = await ask(
                        ctx, bot,
                        f"I found an active project for {customer.get('name')}: `{existing.get('project_name')}`.\n"
                        "Reply `open` to work on it or `new` to create another project."
                    )
                    if reply.strip().lower() == "open":
                        await project_workspace(ctx, bot, customer, existing)
                        return
                    if reply.strip().lower() != "new":
                        await ctx.send("Okay — no project changes made.")
                        return
                else:
                    lines = [f"I found {len(projects)} active projects for {customer.get('name')}:"]
                    for idx, p in enumerate(projects, start=1):
                        lines.append(f"{idx}. {p.get('project_name')}")
                    lines.append(f"{len(projects) + 1}. Create a new project")
                    await ctx.send("\n".join(lines))
                    reply = await ask(ctx, bot, "Which one?")
                    if not reply.isdigit():
                        await ctx.send("I couldn't match that selection.")
                        return
                    selected = int(reply)
                    if 1 <= selected <= len(projects):
                        await project_workspace(ctx, bot, customer, projects[selected - 1])
                        return
                    if selected != len(projects) + 1:
                        await ctx.send("I couldn't match that selection.")
                        return

            project_name = await ask(ctx, bot, "What are we calling this project?")
            if not project_name.strip():
                await ctx.send("I need a project name.")
                return

            project = create_crudo_project(customer["id"], project_name)
            await ctx.send(f"🔥 Created `{project_name}` for {customer.get('name')}.\nNow let's build the punch list.")

            raw = await ask(
                ctx, bot,
                "What is left to do?\n"
                "Send one item, or paste several separated by commas, semicolons, or new lines.\n"
                "Reply `skip` if you want to build the punch list later."
            )
            if raw.strip().lower() != "skip":
                added = create_crudo_tasks(project["id"], parse_punch_list(raw))
                await ctx.send(f"Added {len(added)} punch-list item{'s' if len(added) != 1 else ''}.")

            await project_workspace(ctx, bot, customer, project)

        except Exception as exc:
            await ctx.send(f"Crudobot project error: `{type(exc).__name__}: {exc}`")


    @bot.command(name="crudomaterial")
    async def crudomaterial(ctx: commands.Context, *, project_query: str = "") -> None:
        """Manually add a purchase or return to Crudobot job costing."""
        if not require_supabase():
            await ctx.send("Crudobot materials need Supabase configured.")
            return
        if not project_query.strip():
            project_query = await ask(ctx, bot, "Which customer or project is this material for?")
        selected = await choose_project_for_receipt(ctx, bot, project_query)
        if not selected:
            return
        project, customer_name = selected

        item = await ask(ctx, bot, "What material?")
        qty_text = await ask(ctx, bot, "How many?")
        cost_text = await ask(ctx, bot, "What was the total cost?")
        kind = (await ask(ctx, bot, "Purchase or return?")).strip().lower()
        try:
            qty = number(qty_text)
            cost = money(cost_text)
            save_manual_material(project, item, qty, cost, transaction_type=kind)
        except Exception as exc:
            await ctx.send(f"Could not save material: `{type(exc).__name__}: {exc}`")
            return
        await ctx.send(
            f"✅ Saved to **{customer_name} — {project.get('project_name')}**: "
            f"{item} · qty {qty:g} · {'return' if kind == 'return' else 'purchase'} ${cost:,.2f}"
        )


    @bot.command(name="crudotime")
    async def crudotime(ctx: commands.Context, *, project_query: str = "") -> None:
        """Review/correct Crudobot's actual time for completed punch-list tasks."""
        if not require_supabase():
            await ctx.send("Crudobot time review needs Supabase configured.")
            return
        if not project_query.strip():
            project_query = await ask(ctx, bot, "Which customer or project are we reviewing time for?")
        selected = await choose_project_for_receipt(ctx, bot, project_query)
        if not selected:
            return
        project, customer_name = selected
        await review_project_task_times(ctx, bot, project, customer_name)

    @bot.command(name="crudoclose")
    async def crudoclose(ctx: commands.Context, *, project_query: str = "") -> None:
        """Open closeout for a completed-punch-list Crudobot project."""
        if not require_supabase():
            await ctx.send("Crudobot closeout needs Supabase configured.")
            return
        if not project_query.strip():
            project_query = await ask(ctx, bot, "Which customer or project are we closing out?")
        selected = await choose_project_for_receipt(ctx, bot, project_query)
        if not selected:
            return
        project, customer_name = selected
        tasks = get_crudo_project_tasks(project["id"])
        _, _, pct = project_progress(tasks)
        if pct < 100:
            await ctx.send(
                f"⚠️ **{customer_name} — {project.get('project_name')}** is only {pct}% complete. "
                "Finish the punch list before closeout."
            )
            return
        customer = get_crudo_project_customer(project)
        await review_project_task_times(ctx, bot, project, customer_name)
        mark_project_ready_for_closeout(project["id"])
        await closeout_workspace(ctx, bot, customer, project)

    @bot.command(name="crudoreceipt")
    async def crudoreceipt(ctx: commands.Context, *, project_query: str = "") -> None:
        """Scan one purchase or return receipt directly into a live Crudobot project."""
        if not require_supabase():
            await ctx.send("Crudobot receipt scanning needs Supabase configured.")
            return
        if len(ctx.message.attachments) != 1:
            await ctx.send(
                "Use: `!crudoreceipt Brandy` and attach exactly one PDF or receipt photo."
            )
            return
        if not project_query.strip():
            project_query = await ask(ctx, bot, "Which customer or project is this receipt for?")

        selected = await choose_project_for_receipt(ctx, bot, project_query)
        if not selected:
            return
        project, customer_name = selected

        attachment = ctx.message.attachments[0]
        content_type = (attachment.content_type or "").split(";", 1)[0].lower()
        if content_type not in SUPPORTED_RECEIPT_TYPES:
            await ctx.send("I can parse PDF, JPG, PNG, or WEBP receipts.")
            return
        if attachment.size and attachment.size > 15 * 1024 * 1024:
            await ctx.send("That receipt is larger than 15 MB. Please use a smaller PDF or image.")
            return

        await ctx.send(
            f"🔎 Reading `{attachment.filename}` for **{customer_name} — {project.get('project_name')}**..."
        )
        try:
            file_bytes = await attachment.read()
            file_sha256 = hashlib.sha256(file_bytes).hexdigest()
            parsed = await asyncio.to_thread(
                parse_receipt_with_openai,
                attachment.filename,
                content_type,
                file_bytes,
            )
            duplicate = receipt_duplicate(project["id"], parsed, file_sha256)
            if duplicate:
                which = (
                    f"Receipt `{duplicate.get('receipt_number')}`" if parsed.get("receipt_number")
                    else "This same receipt file"
                )
                await ctx.send(
                    f"⚠️ {which} is already saved to this project "
                    f"as a {duplicate.get('transaction_type')} from {duplicate.get('vendor')} "
                    f"(${float(duplicate.get('total') or 0):,.2f})."
                )
                return
        except Exception as exc:
            await ctx.send(f"I could not parse that receipt: `{type(exc).__name__}: {exc}`")
            return
        if not receipt_has_usable_data(parsed):
            await ctx.send(
                f"🤷 No pude leer nada en `{attachment.filename}`: no line items and a $0.00 total, "
                "so there is nothing to save. Send `!crudoreceipt` again with a clearer photo or PDF."
            )
            return

        now = receipt_now()
        fallback_date = local_today()
        prune_expired_receipt_sessions(receipt_parse_sessions, now)
        receipt_parse_sessions[receipt_session_key(ctx.channel.id, ctx.author.id)] = {
            "project": project,
            "customer_name": customer_name,
            "parsed": parsed,
            "filename": attachment.filename,
            "sha256": file_sha256,
            "created_at": now,
            "fallback_date": fallback_date,
        }
        preview = format_receipt_preview(project, customer_name, parsed, attachment.filename, fallback_date)
        for start in range(0, len(preview), 1900):
            await ctx.send(preview[start:start + 1900])

    @bot.listen("on_message")
    async def handle_crudobot_receipt_confirmation(message: discord.Message) -> None:
        if message.author.bot:
            return
        # Sweep abandoned previews on any user's message, so a session nobody
        # answers does not sit in memory until its owner next speaks here.
        # The owner's session is read first so an expired one still gets its notice.
        key = receipt_session_key(message.channel.id, message.author.id)
        session = receipt_parse_sessions.get(key)
        prune_expired_receipt_sessions(receipt_parse_sessions, receipt_now())
        if message.content.startswith("!") or not session:
            return

        action = receipt_confirmation_action(message.content)
        if receipt_session_expired(session, receipt_now()):
            receipt_parse_sessions.pop(key, None)
            if action:
                await message.channel.send(
                    "⌛ That receipt preview expired, compa. Nothing was saved. "
                    "Send `!crudoreceipt` with the receipt again."
                )
            return
        if action is None:
            return
        if action == "cancel":
            receipt_parse_sessions.pop(key, None)
            await message.channel.send("🗑️ Receipt discarded. Nothing was saved.")
            return

        try:
            tx, items = save_crudo_receipt(session)
        except Exception as exc:
            # Another preview of the same file was saved first (unique project_id, file_sha256).
            # The transaction insert is the first write, so nothing landed.
            if isinstance(exc, APIError) and exc.code == "23505":
                receipt_parse_sessions.pop(key, None)
                await message.channel.send(
                    "⚠️ This same receipt file is already saved to this project, compa. Nothing new was saved."
                )
                return
            ref = new_ref()
            log_failure(
                ref, "crudobot receipt save", message.author, message.author.id,
                message.channel, exc, kind="LISTENER ERROR",
            )
            await safe_send(message.channel, listener_failure_reply("crudo_receipt", ref), ref)
            return

        receipt_parse_sessions.pop(key, None)
        tx_label = "return" if tx.get("transaction_type") == "return" else "purchase"
        await message.channel.send(
            f"✅ Saved {tx_label} receipt to **{session['customer_name']} — "
            f"{session['project'].get('project_name')}**.\n"
            f"Vendor: {tx.get('vendor')}\n"
            f"Total: ${float(tx.get('total') or 0):,.2f}\n"
            f"Line items harvested: {len(items)}"
        )

    @bot.command(name="crudojc")
    async def crudojc(ctx: commands.Context) -> None:
        reports = load_job_costing_reports()

        if not reports:
            await ctx.send("No job costing reports found in crudo_job_costing.json yet.")
            return

        lines = ["🧾 Available job costing reports:\n"]
        for idx, report in enumerate(reports[:25], start=1):
            lines.append(f"{idx}. {report_title(report)} — {report_type(report)}")

        lines.append("\nReply with a number or search term.")
        await ctx.send("\n".join(lines))

        def check(m: discord.Message) -> bool:
            return (m.author.id == ctx.author.id) and (m.channel.id == ctx.channel.id)

        msg = await bot.wait_for("message", check=check)
        matches = find_reports(msg.content, reports)

        if not matches:
            await ctx.send("I could not find a matching job costing report.")
            return

        await ctx.send(format_report(matches[0]))

        narratives = load_narratives()
        narratives.append({
            "timestamp": now_iso(),
            "type": "job_costing_report_retrieved",
            "job_id": matches[0].get("job_id"),
            "job_name": report_title(matches[0]),
            "query": msg.content,
        })
        save_narratives(narratives)

    @bot.command(name="crudoestimate")
    async def crudoestimate(ctx: commands.Context) -> None:
        reports = load_job_costing_reports()

        if not reports:
            await ctx.send("No job costing reports found yet. I need formatted actuals before I can support estimating.")
            return

        job_type = await ask(ctx, bot, "What are you estimating? Example: `drywall repair`")
        quantity_text = await ask(ctx, bot, "How much? Example: `120 sqft`")

        qty_match = re.search(r"([\d,.]+)", quantity_text)
        quantity = number(qty_match.group(1)) if qty_match else 0
        unit_match = re.search(r"[a-zA-Z]+", quantity_text.replace(qty_match.group(1), "") if qty_match else quantity_text)
        unit = unit_match.group(0).lower() if unit_match else "unit"

        if not quantity:
            await ctx.send("I need a quantity to extrapolate from actuals.")
            return

        matches = comparable_reports(job_type, unit, reports)
        output = format_estimate_basis(job_type, quantity, unit, matches)
        await ctx.send(output[:1900])

        history = load_estimate_history()
        history.append({
            "timestamp": now_iso(),
            "job_type_query": job_type,
            "quantity": quantity,
            "unit": unit,
            "comparable_count": len(matches),
            "output": output,
        })
        save_estimate_history(history)

    @bot.command(name="crudoreport")
    async def crudoreport(ctx: commands.Context) -> None:
        reports = load_job_costing_reports()
        narratives = load_narratives()

        # Keep this grounded. Use local fallback unless/until the schema is rich enough
        # to safely send summarized data to the model.
        report = grounded_theory_summary(reports, narratives)
        await ctx.send(report[:1900])

    # Backward-compatible old commands.
    @crudo_group.command(name="report")
    async def crudo_report_old(ctx: commands.Context) -> None:
        await crudoreport(ctx)

    @crudo_group.command(name="close")
    async def crudo_close_old(ctx: commands.Context) -> None:
        await ctx.send(
            "Crudobot is now report/retrieval first.\n"
            "Use `!crudojc` for job costing reports or `!crudoreport` for business analysis."
        )
