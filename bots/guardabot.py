import math
import os
import re
import sys
import traceback
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple, cast

from discord.ext import commands
from supabase import PostgrestAPIResponse, create_client

SUPABASE_URL = os.getenv("SUPABASE_URL", "")
SUPABASE_KEY = os.getenv("SUPABASE_SERVICE_ROLE_KEY", "")
supabase = create_client(SUPABASE_URL, SUPABASE_KEY)

VALID_ROWS = ["A", "B", "C", "D", "E"]
VALID_COLS = ["1", "2", "3", "4", "5"]

Row = Dict[str, Any]


def response_rows(response: PostgrestAPIResponse) -> List[Row]:
    """Rows of a table query. PostgREST types them as JSON, but table rows are always objects."""
    return cast(List[Row], response.data or [])


def now_iso() -> str:
    return datetime.now().isoformat(timespec="seconds")


def normalize_cell(cell: str) -> Optional[str]:
    cell = (cell or "").strip().upper()
    if re.fullmatch(r"[A-E][1-5]", cell):
        return cell
    return None


def parse_cells(cell_text: str) -> List[str]:
    """Accept A1, A1-A2, or A1,A2,B3."""
    cell_text = (cell_text or "").strip().upper().replace(" ", "")

    if "-" in cell_text:
        start, end = cell_text.split("-", 1)
        start = normalize_cell(start)
        end = normalize_cell(end)
        if not start or not end:
            return []

        row1, col1 = start[0], int(start[1])
        row2, col2 = end[0], int(end[1])
        if row1 != row2:
            return [start, end]

        low, high = sorted([col1, col2])
        return [f"{row1}{c}" for c in range(low, high + 1)]

    cells = []
    for part in cell_text.split(","):
        cell = normalize_cell(part)
        if cell:
            cells.append(cell)
    return cells


# A value is one word (`unit:each`) or a double-quoted phrase (`category:"power tools"`).
ARG_VALUE = r'(?:"([^"]*)"|(\S+))'
ARG_KEYS = ("qty", "loc", "location", "from", "to", "category", "unit", "confirm")
CONFIRM_WORDS = {"yes", "y", "si", "sí"}
LOCATION_HELP = "⚠️ Locations are shelves A1 to E5 (see `!gmap`)."


def get_arg(text: str, key: str, default: Any = None) -> Any:
    match = re.search(rf"\b{re.escape(key)}:{ARG_VALUE}", text, flags=re.IGNORECASE)
    if not match:
        return default
    value = match.group(1) if match.group(1) is not None else match.group(2)
    return value.strip()


def parse_qty(text: str) -> float:
    """Reads `qty:` (default 1); raises ValueError for text that is not a finite number."""
    qty = float(get_arg(text, "qty", 1))
    if not math.isfinite(qty):
        raise ValueError(f"qty is not a finite number: {qty}")
    return qty


def parse_location(text: str, *keys: str) -> Optional[str]:
    """The first of `keys` given, as a shelf cell A1..E5; "" when none is given, None when it is not a cell."""
    for key in keys:
        value = get_arg(text, key)
        if value is not None:
            return normalize_cell(value)
    return ""


def is_confirmed(text: str) -> bool:
    return (get_arg(text, "confirm", "") or "").lower() in CONFIRM_WORDS


def remove_arg_tokens(text: str) -> str:
    stripped = re.sub(
        rf"\b(?:{'|'.join(ARG_KEYS)}):{ARG_VALUE}",
        "",
        text,
        flags=re.IGNORECASE,
    )
    return " ".join(stripped.split())


def find_inventory(item_name: str, location: str = "") -> List[Row]:
    query = (
        supabase.table("inventory_items")
        .select("*")
        .ilike("item_name", f"%{item_name}%")
    )
    if location:
        query = query.eq("location", location.upper())
    return response_rows(query.execute())


def pick_inventory_row(rows: List[Row], item_name: str) -> Tuple[Optional[Row], List[Row]]:
    """The one row a remove or move acts on, and the rows it was chosen from.

    Rows whose name equals `item_name` (ignoring case) win over rows that only contain it.
    The row is None when nothing matched or more than one row is left to choose from.
    """
    wanted = item_name.strip().lower()
    exact = [r for r in rows if str(r.get("item_name") or "").strip().lower() == wanted]
    candidates = exact or rows
    if len(candidates) == 1:
        return candidates[0], candidates
    return None, candidates


def describe_rows(rows: List[Row]) -> List[str]:
    return [
        f"- {row['item_name']} | qty: {float(row.get('quantity') or 0):g} {row.get('unit') or ''} "
        f"| loc: {row.get('location') or '?'}"
        for row in rows[:12]
    ]


def add_or_update_inventory(
    item_name: str,
    qty: float,
    location: str = "",
    category: str = "",
    unit: str = "",
    notes: str = "",
) -> Tuple[Optional[int], float]:
    location = (location or "").upper()
    response = (
        supabase.table("inventory_items")
        .select("*")
        .eq("item_name", item_name)
        .eq("location", location)
        .execute()
    )
    existing = response_rows(response)

    if existing:
        row = existing[0]
        new_qty = float(row.get("quantity") or 0) + float(qty or 0)
        supabase.table("inventory_items").update({
            "quantity": new_qty,
            "category": category or row.get("category", ""),
            "unit": unit or row.get("unit", ""),
            "notes": notes or row.get("notes", ""),
            "updated_at": now_iso(),
        }).eq("id", row["id"]).execute()
        return row["id"], new_qty

    result = response_rows(supabase.table("inventory_items").insert({
        "item_name": item_name,
        "quantity": float(qty or 0),
        "unit": unit,
        "location": location,
        "category": category,
        "notes": notes,
        "updated_at": now_iso(),
    }).execute())
    return (result[0].get("id") if result else None), float(qty or 0)


def subtract_from_row(row: Row, qty: float) -> float:
    """Takes up to `qty` from one inventory row and returns how much it took."""
    current_qty = float(row.get("quantity") or 0)
    take = max(0.0, min(current_qty, float(qty or 0)))
    new_qty = current_qty - take

    # inventory_items represents what physically exists right now.
    # Once an item reaches zero, remove the row instead of keeping dead stock.
    if new_qty <= 0:
        supabase.table("inventory_items").delete().eq("id", row["id"]).execute()
    else:
        supabase.table("inventory_items").update({
            "quantity": new_qty,
            "updated_at": now_iso(),
        }).eq("id", row["id"]).execute()
    return take


def log_inventory_event(
    ctx: commands.Context,
    event_type: str,
    item_name: str,
    qty: float = 0,
    location: str = "",
    unit: str = "",
    notes: str = "",
) -> None:
    """Keep a lightweight physical-inventory audit trail of who changed what; no job-cost data lives here."""
    try:
        supabase.table("material_events").insert({
            "event_type": event_type,
            "item_name": item_name,
            "quantity": float(qty or 0),
            "unit": unit or "",
            "location": location or "",
            "notes": notes or "",
            "discord_user_id": str(ctx.author.id),
            "channel_id": str(ctx.channel.id),
            "guild_id": str(ctx.guild.id) if ctx.guild else None,
        }).execute()
    except Exception:
        # Inventory is the source of truth. An audit-log failure should not undo
        # an otherwise successful physical inventory update, but it must not vanish either.
        print(f"[GUARDABOT] material_events insert failed for {event_type} {item_name!r}", file=sys.stderr)
        traceback.print_exc()


def register_guard(bot: commands.Bot) -> None:

    @bot.command(name="guardabot")
    async def guardabot_help(ctx: commands.Context) -> None:
        await ctx.send(
            "📦 GUARDABOT\n\n"
            "Guardabot tracks what Handley Man physically has on hand, how much, and where it is.\n\n"
            "`!gmap` — show the garage map\n"
            "`!gzone A1-A2 camping equipment` — label garage zones\n"
            "`!gcheck fan box` — find inventory and locations\n"
            "`!gadd wire nuts qty:50 loc:E2 category:electrical unit:each` — add/restock inventory "
            "(two-word values go in quotes: `category:\"power tools\"`)\n"
            "`!gremove wire nuts qty:10 loc:E2` — remove inventory when it leaves storage "
            "(taking the last of something needs `confirm:yes`)\n"
            "`!gmove wire nuts qty:25 from:E2 to:D2` — move inventory to another location\n"
            "Locations are shelves A1 to E5. If more than one item fits the name, I ask which one.\n\n"
            "Receipts, purchases, returns, and job costing now belong to Crudobot."
        )

    @bot.command(name="gmap")
    async def gmap(ctx: commands.Context) -> None:
        response = supabase.table("garage_zones").select("*").execute()
        rows = response_rows(response)
        zone_by_cell = {row["cell"]: row["zone_name"] for row in rows}

        lines = ["🗺️ GARAGE MAP"]
        for r in VALID_ROWS:
            row_parts = []
            for c in VALID_COLS:
                cell = f"{r}{c}"
                row_parts.append(f"{cell}: {zone_by_cell.get(cell, 'empty')}")
            lines.append(" | ".join(row_parts))
        await ctx.send("```" + "\n".join(lines) + "```")

    @bot.command(name="gzone")
    async def gzone(ctx: commands.Context, cells: str = "", *, zone_name: str = "") -> None:
        parsed = parse_cells(cells)
        zone_name = zone_name.strip()
        if not parsed or not zone_name:
            await ctx.send("Use: `!gzone A1-A2 camping equipment`")
            return

        for cell in parsed:
            supabase.table("garage_zones").upsert({
                "cell": cell,
                "zone_name": zone_name,
                "updated_at": now_iso(),
            }).execute()
        await ctx.send(f"✅ Updated map: {', '.join(parsed)} = {zone_name}")

    @bot.command(name="gadd")
    async def gadd(ctx: commands.Context, *, text: str = "") -> None:
        if not text.strip():
            await ctx.send("Use: `!gadd wire nuts qty:50 loc:E2 category:electrical unit:each`")
            return

        try:
            qty = parse_qty(text)
        except ValueError:
            await ctx.send("`qty:` needs to be a number.")
            return
        if qty <= 0:
            await ctx.send("`qty:` needs to be greater than zero.")
            return

        loc = parse_location(text, "loc", "location")
        if loc is None:
            await ctx.send(LOCATION_HELP)
            return
        category = get_arg(text, "category", "") or ""
        unit = get_arg(text, "unit", "") or ""
        item_name = remove_arg_tokens(text)

        if not item_name:
            await ctx.send("I need an item name.")
            return

        _, new_qty = add_or_update_inventory(item_name, qty, location=loc, category=category, unit=unit)
        log_inventory_event(ctx, "add", item_name, qty, location=loc, unit=unit, notes="inventory added/restocked")
        await ctx.send(
            f"✅ Inventory updated: {item_name} +{qty:g}\n"
            f"Location: {loc or '?'}\n"
            f"Now on hand there: {new_qty:g} {unit}".rstrip()
        )

    @bot.command(name="gcheck")
    async def gcheck(ctx: commands.Context, *, item_name: str = "") -> None:
        item_name = item_name.strip()
        if not item_name:
            await ctx.send("Use: `!gcheck fan box`")
            return

        rows = find_inventory(item_name)
        if not rows:
            await ctx.send(f"⚠️ I don’t see `{item_name}` in inventory yet.")
            return

        lines = [f"📦 Inventory check for: {item_name}"]
        for row in rows[:12]:
            lines.append(
                f"- {row['item_name']} | qty: {row['quantity']} {row.get('unit') or ''} "
                f"| loc: {row.get('location') or '?'} | category: {row.get('category') or '?'}"
            )
        await ctx.send("\n".join(lines))

    @bot.command(name="gremove")
    async def gremove(ctx: commands.Context, *, text: str = "") -> None:
        if not text.strip():
            await ctx.send("Use: `!gremove wire nuts qty:10 loc:E2`")
            return

        try:
            qty = parse_qty(text)
        except ValueError:
            await ctx.send("`qty:` needs to be a number.")
            return
        if qty <= 0:
            await ctx.send("`qty:` needs to be greater than zero.")
            return

        loc = parse_location(text, "loc", "location")
        if loc is None:
            await ctx.send(LOCATION_HELP)
            return
        item_name = remove_arg_tokens(text)
        if not item_name:
            await ctx.send("I need an item name.")
            return

        row, candidates = pick_inventory_row(find_inventory(item_name, loc), item_name)
        if not candidates:
            await ctx.send(f"⚠️ I couldn't find `{item_name}`{f' at {loc}' if loc else ''}.")
            return
        if row is None:
            await ctx.send(
                f"⚠️ More than one item fits `{item_name}`, so I did not remove anything:\n"
                + "\n".join(describe_rows(candidates))
                + "\nSay which one with its full name and `loc:`."
            )
            return

        name = row["item_name"]
        row_loc = row.get("location") or ""
        unit = row.get("unit") or ""
        on_hand = float(row.get("quantity") or 0)
        if qty >= on_hand and not is_confirmed(text):
            await ctx.send(
                f"⚠️ That takes all {on_hand:g} {name} at {row_loc or '?'} and deletes it from inventory. "
                f"If that's right, send it again with `confirm:yes`."
            )
            return

        removed = subtract_from_row(row, qty)
        log_inventory_event(ctx, "remove", name, removed, location=row_loc, unit=unit, notes="inventory removed from storage")
        if removed < qty:
            await ctx.send(
                f"⚠️ Removed {removed:g} of requested {qty:g} {name}. "
                f"Inventory was short by {qty - removed:g}."
            )
            return
        await ctx.send(f"✅ Removed: {name} x {removed:g}{f' from {row_loc}' if row_loc else ''}")

    @bot.command(name="gmove")
    async def gmove(ctx: commands.Context, *, text: str = "") -> None:
        if not text.strip():
            await ctx.send("Use: `!gmove wire nuts qty:25 from:E2 to:D2`")
            return

        try:
            qty = parse_qty(text)
        except ValueError:
            await ctx.send("`qty:` needs to be a number.")
            return
        if qty <= 0:
            await ctx.send("`qty:` needs to be greater than zero.")
            return

        source = parse_location(text, "from")
        destination = parse_location(text, "to")
        item_name = remove_arg_tokens(text)

        if not item_name or not source or not destination:
            await ctx.send(
                "Use: `!gmove wire nuts qty:25 from:E2 to:D2`"
                + ("" if source is not None and destination is not None else f"\n{LOCATION_HELP}")
            )
            return
        if source == destination:
            await ctx.send("Source and destination are the same.")
            return

        row, candidates = pick_inventory_row(find_inventory(item_name, source), item_name)
        if row is None and len(candidates) > 1:
            await ctx.send(
                f"⚠️ More than one item at {source} fits `{item_name}`, so I did not move anything:\n"
                + "\n".join(describe_rows(candidates))
                + "\nSay which one with its full name."
            )
            return

        available = float(row.get("quantity") or 0) if row else 0.0
        if row is None or available < qty:
            await ctx.send(
                f"⚠️ I only see {available:g} {item_name} at {source}; "
                f"I did not move anything."
            )
            return

        # The destination keeps the source row's name and metadata, so the item stays one item.
        name = row["item_name"]
        category = row.get("category") or ""
        unit = row.get("unit") or ""
        notes = row.get("notes") or ""

        subtract_from_row(row, qty)
        add_or_update_inventory(name, qty, location=destination, category=category, unit=unit, notes=notes)
        log_inventory_event(ctx, "move", name, qty, location=destination, unit=unit, notes=f"moved from {source} to {destination}")
        await ctx.send(f"✅ Moved: {name} x {qty:g} — {source} → {destination}")

    # Backward-compatible alias. This now means only "remove from physical inventory".
    @bot.command(name="gused")
    async def gused(ctx: commands.Context, *, text: str = "") -> None:
        cleaned = re.sub(r"\bjob:\S+", "", text, flags=re.IGNORECASE).strip()
        await gremove(ctx, text=cleaned)
