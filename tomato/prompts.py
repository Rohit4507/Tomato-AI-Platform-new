"""Versioned prompt registry (M6) — Langfuse-style label promotion.

Prompts are immutable once created: editing means a new version.
A `production` label points at one version; requests may pin an explicit
version (`refund-triage@2`) or just use the label (`refund-triage`).
Promoting is a label flip — live on the next request, no deploy.

Templates use {{variable}} placeholders. Declared variables are extracted
from the template at creation when not given explicitly. Rendering errors
(missing variables) are reported to the caller, never silently empty-filled.

Backends: in-memory (default) and Postgres (pgstore.PostgresPromptRegistry)
behind the same interface; Postgres mode polls so other replicas' promotions
land within ~1s.
"""
import re
import time
from dataclasses import dataclass, field

_VAR = re.compile(r"\{\{\s*([A-Za-z_][A-Za-z0-9_]*)\s*\}\}")
_SLUG = re.compile(r"^[a-z0-9][a-z0-9_\-]*$")


def extract_variables(template: str) -> list[str]:
    seen: list[str] = []
    for name in _VAR.findall(template or ""):
        if name not in seen:
            seen.append(name)
    return seen


def render(template: str, variables: dict) -> str:
    """Substitute {{var}}; raises KeyError listing every missing variable."""
    missing = [v for v in extract_variables(template) if v not in (variables or {})]
    if missing:
        raise KeyError(", ".join(missing))
    return _VAR.sub(lambda m: str((variables or {}).get(m.group(1), "")), template)


def valid_prompt_id(prompt_id) -> bool:
    return isinstance(prompt_id, str) and bool(_SLUG.match(prompt_id))


@dataclass
class PromptVersion:
    id: str
    version: int
    template: str
    variables: list[str] = field(default_factory=list)
    description: str = ""
    created_at: float = field(default_factory=time.time)

    @property
    def ref(self) -> str:
        return f"{self.id}@{self.version}"

    def to_dict(self, include_template: bool = False) -> dict:
        d = {"id": self.id, "version": self.version, "variables": list(self.variables),
             "description": self.description, "created_at": self.created_at}
        if include_template:
            d["template"] = self.template
        return d


class MemoryPromptRegistry:
    def __init__(self) -> None:
        self._prompts: dict[tuple[str, int], PromptVersion] = {}
        self._labels: dict[str, int] = {}        # prompt_id -> production version

    def create(self, prompt_id: str, template: str, variables=None,
               description: str = "", version: int | None = None) -> PromptVersion:
        if not valid_prompt_id(prompt_id):
            raise ValueError("prompt id must be a slug like 'refund-triage'")
        if not isinstance(template, str) or not template.strip():
            raise ValueError("template must be a non-empty string")
        if version is None:
            existing = [v for (i, v) in self._prompts if i == prompt_id]
            version = (max(existing) + 1) if existing else 1
        if not isinstance(version, int) or version < 1:
            raise ValueError("version must be a positive integer")
        if (prompt_id, version) in self._prompts:
            raise ValueError(f"prompt {prompt_id}@{version} already exists (immutable)")
        pv = PromptVersion(id=prompt_id, version=version, template=template,
                           variables=list(variables) if variables else extract_variables(template),
                           description=description or "")
        self._prompts[(prompt_id, version)] = pv
        return pv

    def get(self, prompt_id: str, version: int | None = None) -> PromptVersion | None:
        if version is not None:
            return self._prompts.get((prompt_id, int(version)))
        prod = self._labels.get(prompt_id)
        if prod is not None:
            pv = self._prompts.get((prompt_id, prod))
            if pv is not None:
                return pv
        existing = [v for (i, v) in self._prompts if i == prompt_id]
        if not existing:
            return None
        return self._prompts[(prompt_id, max(existing))]

    def promote(self, prompt_id: str, version: int) -> PromptVersion:
        pv = self.get(prompt_id, version)
        if pv is None:
            raise KeyError(f"prompt {prompt_id}@{version} not found")
        self._labels[prompt_id] = pv.version
        return pv

    def production(self, prompt_id: str) -> int | None:
        return self._labels.get(prompt_id)

    def list_prompts(self) -> dict:
        out: dict[str, dict] = {}
        for (pid, ver), pv in sorted(self._prompts.items()):
            entry = out.setdefault(pid, {"id": pid, "versions": [], "production": None})
            entry["versions"].append(pv.to_dict(include_template=False))
        for pid, entry in out.items():
            entry["production"] = self._labels.get(pid)
        return out

    def list_versions(self, prompt_id: str) -> list[PromptVersion]:
        return [pv for (i, _v), pv in sorted(self._prompts.items()) if i == prompt_id]


# --------------------------------------------------------------------------
# seed content (created only when the registry is completely empty)
# --------------------------------------------------------------------------
SEED_PROMPTS = [
    ("refund-triage",
     "You are Tomato's refund assistant. Help the customer with their refund "
     "for order {{order_id}}. Be polite and concise.",
     ["order_id"], "v1: basic refund help"),
    ("refund-triage",
     "You are Tomato's refund assistant.\n"
     "Rules:\n"
     "- The customer's order id is {{order_id}}.\n"
     "- If the refund amount is above ₹5,000, escalate to a human agent.\n"
     "- Confirm the timeline: refunds arrive in 5-7 business days.\n"
     "- Be empathetic and concise.\n"
     "Customer issue: {{issue}}",
     ["order_id", "issue"], "v2: escalation rule + timeline + empathy"),
]

SEED_DATASET = ("refund-smoke", [
    {"id": "timeline", "input": "When will my refund arrive?",
     "variables": {"order_id": "ORD-1001", "issue": "refund not received yet"},
     "expected": {"type": "contains", "value": "5-7"}},
    {"id": "escalation", "input": "My refund of ₹9,000 is stuck for weeks",
     "variables": {"order_id": "ORD-1002", "issue": "large refund stuck"},
     "expected": {"type": "contains", "value": "escalate"}},
])


def seed_if_empty(registry, eval_store) -> bool:
    """Create the demo refund prompt v1+v2 (production=v1) and the
    refund-smoke eval dataset when missing. Never overwrites existing
    prompts/datasets; each half seeds independently so a partial failure
    (e.g. DB down mid-seed) self-heals on the next boot."""
    seeded = False
    try:
        if not registry.list_prompts():
            for pid, template, variables, desc in SEED_PROMPTS:
                registry.create(pid, template, variables=variables, description=desc)
            registry.promote("refund-triage", 1)
            seeded = True
    except Exception:   # noqa: BLE001 — seeding must never break boot
        return seeded
    if eval_store is not None:
        try:
            name, cases = SEED_DATASET
            if eval_store.get_dataset(name) is None:
                eval_store.create_dataset(name, cases)
                seeded = True
        except Exception:   # noqa: BLE001
            pass
    return seeded
