import math
import random
from dataclasses import dataclass, field
from datetime import datetime, timedelta

import pandas as pd

START = datetime(2026, 1, 5)
DAYS = 56
CUTOFF = 42
PLATFORMS = {"web": 0.35, "desktop": 0.15, "ios": 0.25, "android": 0.25}
VERSIONS = {"web": "web", "desktop": "4.1.0", "ios": "5.2.1", "android": "2.2.4"}
FEATURES = ("chat", "summarize", "code", "search")
MODELS = ("small", "medium", "large")
PRICE = {"small": (0.1, 0.4), "medium": (0.5, 1.5), "large": (3.0, 15.0)}
COUNTRIES = ("US", "IN", "DE", "BR", "GB", None)


@dataclass(frozen=True)
class Scenario:
    users: int = 10000
    seed: int = 7
    base_conversion: float = 0.08
    lift: float = 0.03
    release_day: int = 28
    release_version: str = "2.3.0"
    retention_drop: float = 0.4
    latency_day: int = 35
    latency_factor: float = 1.6
    cost_day: int = 42
    cost_factor: float = 2.0
    late_share: float = 0.2
    duplicate_share: float = 0.005


@dataclass
class World:
    scenario: Scenario
    users: pd.DataFrame
    users_at_cutoff: pd.DataFrame
    events: pd.DataFrame
    interactions: pd.DataFrame
    assignments: pd.DataFrame
    batches: dict[int, dict[str, pd.DataFrame]] = field(default_factory=dict)


def at(day: int, seconds: int) -> datetime:
    return START + timedelta(days=day, seconds=seconds)


def simulate(sc: Scenario) -> World:
    rng = random.Random(sc.seed)
    users, history, events, interactions, assignments = [], [], [], [], []
    for uid in range(1, sc.users + 1):
        signup_day = rng.randrange(0, 49)
        platform = rng.choices(list(PLATFORMS), weights=list(PLATFORMS.values()))[0]
        affected = platform == "android" and signup_day >= sc.release_day
        version = sc.release_version if affected else VERSIONS[platform]
        variant = rng.choice(("control", "treatment"))
        signup_at = at(signup_day, rng.randrange(8 * 3600, 12 * 3600))
        assignments.append((uid, "onboarding_v2", variant, signup_at))
        rate = sc.base_conversion + (sc.lift if variant == "treatment" else 0.0)
        convert_offset = rng.randint(1, 12) if rng.random() < rate else None
        team_offset = convert_offset + rng.randint(3, 10) if convert_offset and rng.random() < 0.2 else None
        plan_changes = [(signup_at, "free")]
        active = [0]
        for d in range(1, DAYS - signup_day):
            p = 0.45 * (0.93**d) * (1 - sc.retention_drop if affected else 1.0)
            if rng.random() < p or d in (convert_offset, team_offset):
                active.append(d)
        for offset in active:
            day = signup_day + offset
            sessions = 1 if offset == 0 else 1 + int(rng.random() < 0.4)
            t = signup_at if offset == 0 else at(day, rng.randrange(7 * 3600, 11 * 3600))
            for s_i in range(sessions):
                if s_i:
                    t += timedelta(
                        seconds=rng.randint(1801, 2400)
                        if rng.random() < 0.5
                        else rng.randint(3 * 3600, 6 * 3600)
                    )
                names = ["app_open"]
                if offset == 0 and s_i == 0:
                    names += ["onboarding_step"] * 3
                names += ["feature_use"] * rng.randint(1, 4) + ["agent_request"] * rng.randint(0, 3)
                if s_i == 0 and offset == convert_offset:
                    names.append("upgrade_click")
                if s_i == 0 and offset == team_offset:
                    names.append("upgrade_click")
                for name in names:
                    eid = f"evt_{len(events) + 1:09d}"
                    events.append((eid, uid, name, platform, version, t))
                    if name == "agent_request":
                        model = rng.choice(MODELS)
                        feature = rng.choice(FEATURES)
                        latency = math.exp(rng.gauss(math.log(800), 0.4))
                        if model == "large" and day >= sc.latency_day:
                            latency *= sc.latency_factor
                        tin, tout = rng.randint(50, 4000), rng.randint(20, 1500)
                        pin, pout = PRICE[model]
                        cost = (tin * pin + tout * pout) / 1_000_000
                        if feature == "code" and day >= sc.cost_day:
                            cost *= sc.cost_factor
                        rating = rng.choice((-1, 1)) if rng.random() < 0.3 else None
                        interactions.append(
                            (
                                f"agt_{len(interactions) + 1:09d}",
                                uid,
                                feature,
                                model,
                                round(latency),
                                tin,
                                tout,
                                round(cost, 6),
                                rng.random() < 0.93,
                                rating,
                                t,
                            )
                        )
                    if name == "upgrade_click":
                        plan_changes.append((t, "pro" if plan_changes[-1][1] == "free" else "team"))
                    t += timedelta(
                        seconds=rng.randint(600, 1800) if rng.random() < 0.1 else rng.randint(10, 300)
                    )
        email = f"user{uid}@example.com"
        country = rng.choice(COUNTRIES)
        for changed_at, plan in plan_changes:
            history.append((uid, email, platform, version, country, plan, signup_at, changed_at))
        users.append(history[-1])
    cols = ["user_id", "email", "platform", "app_version", "country", "plan", "signup_at", "updated_at"]
    hist = pd.DataFrame(history, columns=cols)
    cutoff = START + timedelta(days=CUTOFF)
    world = World(
        scenario=sc,
        users=pd.DataFrame(users, columns=cols),
        users_at_cutoff=hist[hist.updated_at < cutoff].groupby("user_id").tail(1).reset_index(drop=True),
        events=pd.DataFrame(
            events, columns=["event_id", "user_id", "event_name", "platform", "app_version", "event_time"]
        ),
        interactions=pd.DataFrame(
            interactions,
            columns=[
                "interaction_id",
                "user_id",
                "feature",
                "model",
                "latency_ms",
                "tokens_in",
                "tokens_out",
                "cost_usd",
                "success",
                "rating",
                "created_at",
            ],
        ),
        assignments=pd.DataFrame(assignments, columns=["user_id", "experiment", "variant", "assigned_at"]),
    )
    world.interactions["rating"] = world.interactions["rating"].astype("Int64")
    world.batches = split(world, rng)
    return world


def split(w: World, rng: random.Random) -> dict[int, dict[str, pd.DataFrame]]:
    cutoff = START + timedelta(days=CUTOFF)
    late_from = cutoff - timedelta(days=2)
    out: dict[int, dict[str, pd.DataFrame]] = {1: {}, 2: {}}
    for name, df, ts in (
        ("events", w.events, "event_time"),
        ("agent_interactions", w.interactions, "created_at"),
    ):
        late = (
            (df[ts] >= late_from)
            & (df[ts] < cutoff)
            & pd.Series([rng.random() < w.scenario.late_share for _ in range(len(df))], index=df.index)
        )
        first = df[(df[ts] < cutoff) & ~late]
        second = df[(df[ts] >= cutoff) | late]
        dupes = first.sample(frac=w.scenario.duplicate_share, random_state=rng.randrange(10**6))
        inner = second.sample(frac=w.scenario.duplicate_share, random_state=rng.randrange(10**6))
        out[1][name] = first
        out[2][name] = pd.concat([second, dupes, inner]).sample(frac=1.0, random_state=rng.randrange(10**6))
    a = w.assignments
    out[1]["experiment_assignments"] = a[a.assigned_at < cutoff]
    out[2]["experiment_assignments"] = a[a.assigned_at >= cutoff]
    out[1]["users"] = w.users_at_cutoff
    out[2]["users"] = w.users
    return out
