# ABOUTME: The draft the agent (or a person through the skill) produces: steps, parts table and open questions.
# ABOUTME: Pages are 1-based PDF indices, never printed page codes; check, write, compare and submit all read this.
from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Annotated, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

PageNumber = Annotated[int, Field(ge=1)]
Quantity = Annotated[int, Field(ge=0)]


class DraftError(ValueError):
    """Raised when a draft file cannot be read or does not match the schema."""


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class PartUse(_Strict):
    code: str
    name: str | None = None
    quantity: Quantity | None = None

    @field_validator("code")
    @classmethod
    def _strip_code(cls, value: str) -> str:
        return value.strip()


class Step(_Strict):
    label: str
    number: int | None
    title: str
    task: str
    source_pages: list[PageNumber]
    parts: list[PartUse] = Field(default_factory=list)
    hardware: list[PartUse] = Field(default_factory=list)
    figures: list[str] = Field(default_factory=list)
    cautions: list[str] = Field(default_factory=list)
    crew: str | None = None


class TableEntry(_Strict):
    code: str
    name: str
    quantity: Quantity
    kind: Literal["part", "hardware"]

    @field_validator("code")
    @classmethod
    def _strip_code(cls, value: str) -> str:
        return value.strip()


class PartsTable(_Strict):
    source_pages: list[PageNumber]
    entries: list[TableEntry]


class Draft(_Strict):
    manual_title: str
    steps: list[Step]
    parts_table: PartsTable
    open_questions: list[str] = Field(default_factory=list)

    def ordered(self) -> Draft:
        """Steps sorted by first PDF page (pageless steps last, in their order); pages sorted and deduplicated."""
        steps = [step.model_copy(update={"source_pages": sorted(set(step.source_pages))}) for step in self.steps]
        steps.sort(key=lambda s: (not s.source_pages, s.source_pages[0] if s.source_pages else 0))
        table = self.parts_table.model_copy(update={"source_pages": sorted(set(self.parts_table.source_pages))})
        return self.model_copy(update={"steps": steps, "parts_table": table})

    def canonical_hash(self) -> str:
        payload = json.dumps(self.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def draft_json_schema() -> dict[str, object]:
    return dict(Draft.model_json_schema())


def load_draft(path: Path) -> Draft:
    suffix = path.suffix.lower()
    if suffix not in {".json", ".yaml", ".yml"}:
        raise DraftError(f"{path.name}: a draft must be a .json, .yaml or .yml file")
    try:
        text = path.read_text(encoding="utf-8")
        data = json.loads(text) if suffix == ".json" else yaml.safe_load(text)
    except (OSError, ValueError, yaml.YAMLError) as exc:
        raise DraftError(f"{path.name}: cannot read draft: {exc}") from exc
    try:
        return Draft.model_validate(data)
    except ValidationError as exc:
        raise DraftError(f"{path.name}: {exc}") from exc


def save_draft(draft: Draft, path: Path) -> None:
    path.write_text(json.dumps(draft.model_dump(mode="json"), indent=2) + "\n", encoding="utf-8")
