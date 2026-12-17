from datetime import datetime, timedelta

import numpy as np
import pandas as pd

from fl_model.simulate import CUTOFF, DAYS, START, World

DAY = 86400


def fct_sessions(events: pd.DataFrame) -> pd.DataFrame:
    e = events.sort_values(["user_id", "event_time", "event_id"]).copy()
    gap = e.groupby("user_id")["event_time"].diff().dt.total_seconds()
    e["session_number"] = (gap.isna() | (gap > 1800)).astype(int).groupby(e["user_id"]).cumsum()
    s = (
        e.groupby(["user_id", "session_number"])
        .agg(
            platform=("platform", "min"),
            started_at=("event_time", "min"),
            ended_at=("event_time", "max"),
            events=("event_id", "count"),
        )
        .reset_index()
    )
    s["duration_seconds"] = (s.ended_at - s.started_at).dt.total_seconds().astype(int)
    s["session_id"] = s.user_id.astype(str) + "-" + s.session_number.astype(str)
    return s


def dim_users(w: World) -> pd.DataFrame:
    a = w.assignments[["user_id", "variant"]]
    return w.users.merge(a, on="user_id", how="left")


def dim_users_history(w: World) -> pd.DataFrame:
    cols = ["user_id", "plan", "updated_at"]
    m = w.users[cols].merge(w.users_at_cutoff[cols], on="user_id", how="left", suffixes=("", "_cut"))
    seen = m.updated_at_cut.notna()
    changed = seen & (m.updated_at != m.updated_at_cut)
    first = pd.DataFrame(
        {
            "user_id": m.user_id[seen],
            "plan": m.plan_cut[seen],
            "valid_from": m.updated_at_cut[seen],
            "valid_to": m.updated_at.where(changed)[seen],
        }
    )
    latest = ~seen | changed
    last = pd.DataFrame(
        {
            "user_id": m.user_id[latest],
            "plan": m.plan[latest],
            "valid_from": m.updated_at[latest],
            "valid_to": pd.NaT,
        }
    )
    h = pd.concat([first, last], ignore_index=True)
    h["is_current"] = h.valid_to.isna()
    return h


def per_user_flags(w: World) -> pd.DataFrame:
    u = w.users[["user_id", "platform", "signup_at"]]
    e = w.events.merge(u[["user_id", "signup_at"]], on="user_id")
    since = (e.event_time - e.signup_at).dt.total_seconds()
    flags = (
        pd.DataFrame(
            {
                "user_id": e.user_id,
                "onboarded": (e.event_name == "onboarding_step").astype(int),
                "used_feature": ((e.event_name == "feature_use") & (since < 7 * DAY)).astype(int),
                "upgraded": ((e.event_name == "upgrade_click") & (since < 14 * DAY)).astype(int),
            }
        )
        .groupby("user_id")
        .max()
    )
    return u.merge(flags, left_on="user_id", right_index=True, how="left").fillna(
        {"onboarded": 0, "used_feature": 0, "upgraded": 0}
    )


def mart_funnel(w: World) -> pd.DataFrame:
    f = per_user_flags(w)
    f["signup_date"] = f.signup_at.dt.normalize()
    f["activated"] = f.onboarded * f.used_feature
    f["converted"] = f.activated * f.upgraded
    return (
        f.groupby(["signup_date", "platform"])
        .agg(
            signed_up=("user_id", "count"),
            onboarded=("onboarded", "sum"),
            activated=("activated", "sum"),
            converted=("converted", "sum"),
        )
        .reset_index()
    )


def mart_retention(w: World) -> pd.DataFrame:
    u = w.users[["user_id", "platform", "app_version", "signup_at"]].copy()
    u["signup_date"] = u.signup_at.dt.normalize()
    act = w.events[["user_id", "event_time"]].assign(event_date=w.events.event_time.dt.normalize())
    act = act[["user_id", "event_date"]].drop_duplicates().merge(u, on="user_id")
    act["cohort_week"] = ((act.signup_date - pd.Timestamp(START)).dt.days // 7).astype(int)
    act["week_number"] = ((act.event_date - act.signup_date).dt.days // 7).astype(int)
    keys = ["cohort_week", "platform", "app_version"]
    cohorts = act[act.week_number == 0].groupby(keys).user_id.nunique().rename("cohort_users").reset_index()
    r = (
        act.groupby([*keys, "week_number"])
        .user_id.nunique()
        .rename("active_users")
        .reset_index()
        .merge(cohorts, on=keys)
    )
    r["retention"] = r.active_users / r.cohort_users
    return r


def mart_experiment(w: World) -> pd.DataFrame:
    f = per_user_flags(w).merge(w.assignments[["user_id", "variant"]], on="user_id")
    end = START + timedelta(days=DAYS)
    f = f[(end - f.signup_at).dt.total_seconds() >= 14 * DAY]
    c, t = f[f.variant == "control"], f[f.variant == "treatment"]
    nc, xc, nt, xt = len(c), int(c.upgraded.sum()), len(t), int(t.upgraded.sum())
    rc, rt = xc / nc, xt / nt
    se = float(np.sqrt(rc * (1 - rc) / nc + rt * (1 - rt) / nt))
    lift = rt - rc
    return pd.DataFrame(
        [
            {
                "experiment": "onboarding_v2",
                "control_users": nc,
                "control_converted": xc,
                "treatment_users": nt,
                "treatment_converted": xt,
                "control_rate": rc,
                "treatment_rate": rt,
                "lift": lift,
                "std_error": se,
                "z_score": lift / se,
                "ci_low": lift - 1.96 * se,
                "ci_high": lift + 1.96 * se,
                "sample_ratio_gap": abs(nt - nc) / (nt + nc),
                "srm_chi_square": (nt - nc) ** 2 / (nt + nc),
            }
        ]
    )


def mart_agent_daily(w: World) -> pd.DataFrame:
    i = w.interactions.assign(created_date=w.interactions.created_at.dt.normalize())
    g = i.groupby(["created_date", "model", "feature"])
    out = g.agg(
        interactions=("interaction_id", "count"),
        success_rate=("success", "mean"),
        cost_usd=("cost_usd", "sum"),
    )
    out["cost_per_interaction"] = out.cost_usd / out.interactions
    out["latency_p50"] = g.latency_ms.quantile(0.5)
    out["latency_p95"] = g.latency_ms.quantile(0.95)
    return out.reset_index()


def cutoff_ts() -> datetime:
    return START + timedelta(days=CUTOFF)
