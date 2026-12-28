"""Team/key store. In-memory by default; Postgres-backed implementation
(PostgresTeamStore in pgstore.py) exposes this same interface and is used
when DATABASE_URL is set — main.py only depends on the interface:
create_eval_team / authenticate / get_team / team_count / update_team."""
import hashlib
import secrets
import time
import uuid
from dataclasses import dataclass, field

_POLICIES = ("cheapest", "fastest", "best_quality")


def _hash_key(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()


@dataclass
class Team:
    id: str
    name: str
    api_key_hash: str
    api_key_prefix: str
    rpm: int = 60
    budget_inr: float | None = None
    budget_micro_inr: int | None = None
    token_budget: int | None = None
    blocked_topics: list[str] = field(default_factory=list)
    policy: str = "cheapest"          # cheapest | fastest | best_quality
    cache_enabled: bool = True
    cache_threshold: float | None = None   # None -> gateway default
    cache_ttl_s: float | None = None       # None -> gateway default
    shadow_model: str | None = None        # Phase 6 G3: mirror traffic here (background)
    ab_model: str | None = None            # Phase 6 bonus: bucket-B model for "auto"
    ab_percent: int = 0                    # 0..100 share of auto traffic bucketed to B
    created_at: float = field(default_factory=time.time)


def make_eval_team(payload: dict) -> tuple[Team, str]:
    """Validate an eval-hook payload and build a Team + raw key.

    Shared by the in-memory Store and PostgresTeamStore so validation can
    never drift between backends. Brief-required fields: rpm, budget_inr,
    blocked_topics. Optional extras: name, token_budget, policy,
    cache_enabled, cache_threshold, cache_ttl_s.
    """
    if not isinstance(payload, dict):
        raise ValueError("body must be a JSON object")
    rpm = payload.get("rpm", 60)
    budget_inr = payload.get("budget_inr")
    blocked = payload.get("blocked_topics", [])
    token_budget = payload.get("token_budget")
    policy = payload.get("policy", "cheapest")
    cache_threshold = payload.get("cache_threshold")
    cache_ttl_s = payload.get("cache_ttl_s")
    cache_enabled = payload.get("cache_enabled")
    shadow_model = payload.get("shadow_model")
    ab_model = payload.get("ab_model")
    ab_percent = payload.get("ab_percent", 0)
    name = payload.get("name") or f"eval-{uuid.uuid4().hex[:8]}"

    if not isinstance(rpm, int) or isinstance(rpm, bool) or rpm <= 0:
        raise ValueError("rpm must be a positive integer")
    if budget_inr is not None and (not isinstance(budget_inr, (int, float))
                                    or isinstance(budget_inr, bool) or budget_inr < 0):
        raise ValueError("budget_inr must be a non-negative number")
    if not isinstance(blocked, list) or not all(isinstance(x, str) for x in blocked):
        raise ValueError("blocked_topics must be a list of strings")
    if token_budget is not None and (not isinstance(token_budget, int)
                                     or isinstance(token_budget, bool) or token_budget < 0):
        raise ValueError("token_budget must be a non-negative integer")
    if policy not in _POLICIES:
        raise ValueError(f"policy must be one of {_POLICIES}")
    if cache_threshold is not None and (not isinstance(cache_threshold, (int, float))
                                        or isinstance(cache_threshold, bool)
                                        or not 0.5 <= float(cache_threshold) <= 0.999):
        raise ValueError("cache_threshold must be between 0.5 and 0.999")
    if cache_ttl_s is not None and (not isinstance(cache_ttl_s, (int, float))
                                    or isinstance(cache_ttl_s, bool) or float(cache_ttl_s) <= 0):
        raise ValueError("cache_ttl_s must be a positive number")
    if cache_enabled is not None and not isinstance(cache_enabled, bool):
        raise ValueError("cache_enabled must be a boolean")
    if shadow_model is not None and (not isinstance(shadow_model, str) or not shadow_model):
        raise ValueError("shadow_model must be a non-empty string or null")
    if ab_model is not None and (not isinstance(ab_model, str) or not ab_model):
        raise ValueError("ab_model must be a non-empty string or null")
    if not isinstance(ab_percent, int) or isinstance(ab_percent, bool) \
            or not 0 <= ab_percent <= 100:
        raise ValueError("ab_percent must be an integer between 0 and 100")
    if not isinstance(name, str):
        raise ValueError("name must be a string")

    raw_key = "tmt_" + secrets.token_urlsafe(24)
    team = Team(
        id="team_" + uuid.uuid4().hex[:12],
        name=name,
        api_key_hash=_hash_key(raw_key),
        api_key_prefix=raw_key[:12],
        rpm=rpm,
        budget_inr=budget_inr,
        budget_micro_inr=int(budget_inr * 1_000_000) if budget_inr is not None else None,
        token_budget=token_budget,
        blocked_topics=[b.lower() for b in blocked],
        policy=policy,
        # Cache defaults ON even for budgeted teams (M4 must be reachable
        # with a plain {budget_inr} team). Budget-exhaustion tests that
        # repeat one prompt can opt out per team (cache_enabled=false at
        # creation) or per request (X-Tomato-Cache: off header).
        cache_enabled=True if cache_enabled is None else cache_enabled,
        cache_threshold=float(cache_threshold) if cache_threshold is not None else None,
        cache_ttl_s=float(cache_ttl_s) if cache_ttl_s is not None else None,
        shadow_model=shadow_model,
        ab_model=ab_model,
        ab_percent=ab_percent,
    )
    return team, raw_key


class Store:
    def __init__(self) -> None:
        self._teams: dict[str, Team] = {}
        self._by_hash: dict[str, Team] = {}

    # -- eval hook -------------------------------------------------------
    def create_eval_team(self, payload: dict) -> tuple[Team, str]:
        team, raw_key = make_eval_team(payload)
        self._teams[team.id] = team
        self._by_hash[team.api_key_hash] = team
        return team, raw_key

    # -- auth ------------------------------------------------------------
    def authenticate(self, authorization: str | None) -> Team | None:
        if not authorization or not authorization.lower().startswith("bearer "):
            return None
        token = authorization[7:].strip()
        return self._by_hash.get(_hash_key(token))

    def get_team(self, team_id: str) -> Team | None:
        return self._teams.get(team_id)

    def team_count(self) -> int:
        return len(self._teams)

    def list_teams(self) -> list[Team]:
        return list(self._teams.values())

    def rotate_key(self, team_id: str) -> str | None:
        """Issue a fresh key; the old one stops working immediately."""
        team = self._teams.get(team_id)
        if team is None:
            return None
        raw_key = "tmt_" + secrets.token_urlsafe(24)
        self._by_hash.pop(team.api_key_hash, None)
        team.api_key_hash = _hash_key(raw_key)
        team.api_key_prefix = raw_key[:12]
        self._by_hash[team.api_key_hash] = team
        return raw_key

    def revoke_key(self, team_id: str) -> bool:
        """Kill the team's current key (hash replaced with an unknown value)."""
        team = self._teams.get(team_id)
        if team is None:
            return False
        self._by_hash.pop(team.api_key_hash, None)
        team.api_key_hash = _hash_key(secrets.token_urlsafe(32))
        team.api_key_prefix = "revoked"
        return True

    def update_team(self, team_id: str, **fields) -> Team | None:
        team = self._teams.get(team_id)
        if team is None:
            return None
        allowed = {"name", "rpm", "budget_inr", "budget_micro_inr", "token_budget",
                   "blocked_topics", "policy", "cache_enabled", "cache_threshold",
                   "cache_ttl_s", "shadow_model", "ab_model", "ab_percent"}
        for k, v in fields.items():
            if k in allowed:
                if k == "blocked_topics":
                    v = [str(x).lower() for x in v]
                setattr(team, k, v)
        return team
