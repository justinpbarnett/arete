from __future__ import annotations

import hashlib
import json
import math
import re
import sqlite3
import statistics
from collections import Counter, defaultdict
from collections.abc import Sequence
from datetime import UTC, datetime, time, timedelta
from decimal import Decimal

from . import attention, config, control, derived, jev_verdicts, prices, principals, run_lines, util
from . import derived_stores as _derived_stores  # noqa: F401
from .store import db as foundation
from .store import events as events_store
from .store import inbox as inbox_store

CHARTS = ("shipped", "flow", "needs-you", "cost", "grid", "burnup", "evals", "jev", "cycle", "faults")
DEFAULT_DAYS = 7.0
MAX_WINDOW_DAYS = 36_500.0
COST_GROUPINGS = ("step", "kind", "model", "route", "day", "runner", "loop")
SHIPPED_STATUSES = frozenset(("pr", "merged", "done"))
FAILED_STATUSES = frozenset(("failed", "rejected", "interrupted"))
LANDED_OUTCOMES = frozenset(("landed", "merged", "pushed"))
BASELINE_EVAL_SOURCE = "worktree"

CHART_STORES: dict[str, tuple[str, ...]] = {
    "shipped": ("runs.cost_nusd",),
    "flow": ("runs.cost_nusd",),
    "needs-you": ("runs.cost_nusd",),
    "cost": ("runs.cost_nusd", "runs.tokens_in", "runs.tokens_out"),
    "grid": ("runs.cost_nusd",),
    "burnup": ("runs.cost_nusd",),
    "evals": ("runs.cost_nusd",),
    "jev": ("runs.cost_nusd",),
    "cycle": ("runs.cost_nusd",),
    "faults": ("runs.cost_nusd",),
}


class ValidationError(ValueError):
    pass

_SEQ_RE = re.compile(r"(?:^|\D)(\d+)$")


def _parse_seq(mark: str | None) -> int | None:
    if not mark:
        return None
    text = str(mark).strip()
    if text.isascii() and text.isdigit():
        return int(text)
    if "." in text:
        tail = text.rsplit(".", 1)[1]
        if tail.isascii() and tail.isdigit():
            return int(tail)
    if m := _SEQ_RE.search(text):
        return int(m.group(1))
    return None


def _has_money_contract(conn: sqlite3.Connection) -> bool:
    return foundation.migration_applied(foundation.MONEY_CONTRACT_SCHEMA, conn)


def _has_money_backfill(conn: sqlite3.Connection) -> bool:
    return foundation.migration_applied(foundation.MONEY_BACKFILL_SCHEMA, conn)


def _has_money_expand(conn: sqlite3.Connection) -> bool:
    return foundation.migration_applied(foundation.MONEY_EXPAND_SCHEMA, conn)


def _validate_days(days: float | None, default: float = DEFAULT_DAYS) -> float:
    if days is None:
        return default
    if isinstance(days, bool) or not isinstance(days, (int, float)):
        raise ValueError("days must be a finite nonnegative number")
    try:
        d = float(days)
    except (OverflowError, ValueError) as exc:
        raise ValueError("days must be a finite nonnegative number") from exc
    if not math.isfinite(d) or d < 0 or d > MAX_WINDOW_DAYS:
        raise ValueError(f"days must be a finite number between 0 and {MAX_WINDOW_DAYS:g}")
    return d


def _nusd_to_usd(nusd: int) -> float:
    val = float(Decimal(nusd) / Decimal(1_000_000_000))
    if not math.isfinite(val):
        raise ValueError("nanodollar value out of finite float range")
    return val


def _window(days: float | None) -> tuple[float, str]:
    d = _validate_days(days, DEFAULT_DAYS)
    try:
        return d, util.iso(util.now() - timedelta(days=d))
    except (OverflowError, ValueError) as exc:
        raise ValueError(f"cannot look back {d:g} days: {exc}") from exc


def _local_day(ts: str) -> str:
    if not ts:
        return ""
    try:
        return util.parse_iso(ts).astimezone().date().isoformat()
    except ValueError:
        return ts[:10]


def _coverage_state(
    conn: sqlite3.Connection,
    chart: str,
    *,
    min_seq: int | None = None,
) -> tuple[int, bool]:
    current_seq = _parse_seq(str(events_store.metadata(conn).get("head") or "")) or 0
    stores = CHART_STORES.get(chart, ("runs.cost_nusd",))
    reg = derived.REGISTRY
    stale = False
    cov = reg.coverage(conn, "charts")
    if not cov.complete:
        stale = True
    recorded_seqs: list[int] = []
    for store_name in stores:
        st = reg.store_status(conn, store_name)
        if not st.fresh:
            stale = True
        seq = _parse_seq(st.recorded_source_mark)
        if seq is None:
            stale = True
        else:
            recorded_seqs.append(seq)
    derived_seq = min(recorded_seqs) if len(recorded_seqs) == len(stores) and recorded_seqs else 0
    if derived_seq < current_seq:
        stale = True
    if min_seq is not None and derived_seq < min_seq:
        stale = True
    return derived_seq, stale


def _billing_class(row: dict) -> str:
    return control.billing_of(row)


def _route_info(row: dict) -> dict[str, str]:
    which = str(row.get("runner") or "")
    model = str(row.get("model") or "")
    billing = _billing_class(row)
    fallback = {
        "claude": "anthropic",
        "codex": "openai" if row.get("auth_mode") == "api_key" else "chatgpt",
        "pi": model.partition("/")[0] if "/" in model else "",
    }.get(which, "")
    provider = str(row.get("provider") or fallback)
    return {
        "runner": which,
        "provider": provider,
        "model": model,
        "billing": billing,
        "name": f"{which or 'no runner'}/{provider or '-'}/{model or 'no model'}/{billing}",
    }


def _safe_nonneg_int(val: object) -> int:
    if isinstance(val, bool):
        return 0
    if type(val) is int:
        return max(0, val)
    if isinstance(val, float) and math.isfinite(val) and val >= 0:
        return int(val)
    return 0


def _reprice_step(
    row: dict,
    kind: str,
    rates_obj: object,
) -> tuple[int | None, int | None, dict | None]:
    runner = str(row.get("runner") or "")
    model = str(row.get("model") or "")
    provider = str(row.get("provider") or "")
    auth_mode = str(row.get("auth_mode") or "")
    tin = _safe_nonneg_int(row.get("tokens_in"))
    tout = _safe_nonneg_int(row.get("tokens_out"))
    cr = _safe_nonneg_int(row.get("cache_read"))
    cw = _safe_nonneg_int(row.get("cache_write"))
    if kind == "models" and isinstance(rates_obj, dict):
        ts = str(row.get("ts") or "")
        try:
            at = util.parse_iso(ts) if ts else util.now()
        except ValueError:
            at = util.now()
        if at.tzinfo is None:
            at = at.replace(tzinfo=UTC)
        quote = prices.applied(rates_obj, runner, (model,), at, tin if _safe_nonneg_int(row.get("turns")) <= 1 else None)
        ref_nusd = prices.reference_nusd(quote, tin, tout, cr, cw)
        if ref_nusd is None:
            return None, None, quote
        paid_nusd = 0 if auth_mode in ("subscription", "local") or runner in ("replay", "guard") else ref_nusd
        return ref_nusd, paid_nusd, quote
    if kind == "billing" and isinstance(rates_obj, prices.BillingPolicy):
        raw_cn = row.get("cost_nusd")
        if isinstance(raw_cn, int) and not isinstance(raw_cn, bool):
            rec_cost: float | None = _nusd_to_usd(max(0, raw_cn))
        else:
            rec_cost = prices.finite_nonnegative_float(row.get("cost_usd"))
        outcome = prices.price_call(
            runner=runner,
            model=model,
            provider=provider,
            auth_mode=auth_mode,
            tokens_in=tin,
            tokens_out=tout,
            cache_read=cr,
            cache_write=cw,
            provider_cost_usd=rec_cost,
            policy=rates_obj,
            selected_local=(auth_mode == "local"),
        )
        return outcome.cost_nusd, outcome.paid_nusd, None
    return None, None, None


def _query_cost(
    conn: sqlite3.Connection,
    *,
    days: float | None = None,
    since_override: str | None = None,
    by: str | None = None,
    price_version: str | None = None,
    run_id: str | None = None,
    step: str | None = None,
) -> dict[str, object]:
    if by is not None and by not in COST_GROUPINGS:
        raise ValidationError(f"cannot group costs by {by}; pick one of {', '.join(COST_GROUPINGS)}")
    if since_override is not None:
        win_days = _validate_days(days, DEFAULT_DAYS)
        since = since_override
    else:
        win_days, since = _window(days)

    reprice_kind = ""
    reprice_obj: object = None
    if price_version:
        reprice_kind, reprice_obj = prices.load_version(price_version)

    backfill = _has_money_backfill(conn)
    expand = _has_money_expand(conn)
    contracted = _has_money_contract(conn)

    if contracted:
        cost_col = "COALESCE(s.cost_nusd, 0)"
    elif expand:
        cost_col = "COALESCE(s.cost_nusd, CAST(round(COALESCE(s.cost_usd, 0.0) * 1e9) AS INTEGER))"
    else:
        cost_col = "CAST(round(COALESCE(s.cost_usd, 0.0) * 1e9) AS INTEGER)"
    paid_col = "s.paid_nusd" if expand else "NULL"
    pv_col = "s.price_version" if expand else "NULL"

    where = ["1=1"]
    params: list[object] = []
    if run_id:
        where.append("s.run_id = ?")
        params.append(run_id)
    else:
        where.append("s.ts >= ?")
        params.append(since)
    if step:
        where.append("(s.step = ? OR s.node = ?)")
        params.extend((step, step))

    rows = [
        dict(r)
        for r in conn.execute(
            f"SELECT s.id, s.run_id, s.step, s.kind AS task_kind, s.runner, s.provider, s.model, s.auth_mode, "  # noqa: S608
            f"{cost_col} AS cost_nusd, {paid_col} AS paid_nusd, {pv_col} AS price_version, "
            f"s.tokens_in, s.tokens_out, s.cache_read, s.cache_write, s.turns, "
            f"s.seconds, s.api_seconds, s.ts, r.loop, r.kind AS run_kind, r.repo "
            f"FROM steps s LEFT JOIN runs r ON r.id = s.run_id "
            f"WHERE {' AND '.join(where)} ORDER BY s.ts, s.id",
            params,
        )
    ]

    group_by = by or "route"
    grouped: dict[str, dict] = {}
    paid_groups: dict[str, dict[str, dict]] = {"model": {}, "runner": {}, "loop": {}, "day": {}}
    route_groups: dict[str, dict] = {}
    model_days: dict[str, dict[str, dict[str, int]]] = {}
    total_cost_nusd = 0
    total_paid_nusd = 0
    total_sub_nusd = 0
    step_items: list[dict[str, object]] = []

    for r in rows:
        route = _route_info(r)
        billing = route["billing"]
        rec_cost_nusd = int(r["cost_nusd"] or 0)
        if backfill and r.get("paid_nusd") is not None:
            rec_paid_nusd = int(r["paid_nusd"])
        else:
            rec_paid_nusd = rec_cost_nusd if billing == "api_key" else 0

        quote_used: dict | None = None
        if reprice_kind:
            rp_cost, rp_paid, quote_used = _reprice_step(r, reprice_kind, reprice_obj)
            eff_cost_nusd = 0 if rp_cost is None else int(rp_cost)
            eff_paid_nusd = 0 if rp_paid is None else int(rp_paid)
        else:
            eff_cost_nusd = 0 if billing in ("local", "replay") else rec_cost_nusd
            eff_paid_nusd = rec_paid_nusd

        eff_sub_nusd = eff_cost_nusd if billing == "subscription" else 0
        total_cost_nusd += eff_cost_nusd
        total_paid_nusd += eff_paid_nusd
        total_sub_nusd += eff_sub_nusd

        if run_id or step or reprice_kind:
            step_items.append({
                "id": r["id"],
                "run_id": r["run_id"],
                "step": r["step"],
                "runner": r["runner"] or "",
                "model": r["model"] or "",
                "provider": route["provider"],
                "auth_mode": r["auth_mode"] or "",
                "price_version": r.get("price_version") or "",
                "recorded_cost_nusd": rec_cost_nusd,
                "recorded_cost_usd": rec_cost_nusd / 1_000_000_000,
                "recorded_paid_nusd": rec_paid_nusd,
                "recorded_paid_usd": rec_paid_nusd / 1_000_000_000,
                "cost_nusd": eff_cost_nusd,
                "cost_usd": eff_cost_nusd / 1_000_000_000,
                "paid_nusd": eff_paid_nusd,
                "paid_usd": eff_paid_nusd / 1_000_000_000,
                "tokens_in": int(r["tokens_in"] or 0),
                "tokens_out": int(r["tokens_out"] or 0),
                "cache_read": int(r["cache_read"] or 0),
                "cache_write": int(r["cache_write"] or 0),
                **({"quote": quote_used} if quote_used is not None else {}),
            })

        # Accumulate route groups
        rrow = route_groups.setdefault(
            route["name"],
            {
                "by": "route",
                "name": route["name"],
                "runs": set(),
                "calls": 0,
                "cost_nusd": 0,
                "paid_nusd": 0,
                "subscription_nusd": 0,
                "runner": route["runner"],
                "provider": route["provider"],
                "model": route["model"],
                "billing": billing,
                "tokens_in": 0,
                "cache_read": 0,
                "cache_write": 0,
                "tokens_out": 0,
                "minutes": 0.0,
                "api_minutes": 0.0,
            },
        )
        rrow["runs"].add(r["run_id"])
        rrow["calls"] += 1
        rrow["cost_nusd"] += eff_cost_nusd
        rrow["paid_nusd"] += eff_paid_nusd
        rrow["subscription_nusd"] += eff_sub_nusd
        for tf in ("tokens_in", "cache_read", "cache_write", "tokens_out"):
            rrow[tf] += int(r.get(tf) or 0)
        rrow["minutes"] += float(r["seconds"] or 0) / 60
        rrow["api_minutes"] += float(r.get("api_seconds") or 0) / 60

        # Accumulate requested `by` grouping
        if group_by == "route":
            gname = route["name"]
        elif group_by == "step":
            gname = r["step"] or "no step"
        elif group_by == "kind":
            gname = r["task_kind"] or "no kind"
        elif group_by == "model":
            gname = r["model"] or "no model"
        elif group_by == "runner":
            gname = r["runner"] or "no runner"
        elif group_by == "loop":
            gname = r["loop"] or r["run_kind"] or r["run_id"] or "no loop"
        else:
            gname = _local_day(str(r["ts"] or ""))

        grow = grouped.setdefault(
            gname,
            {
                "by": group_by,
                "name": gname,
                "runs": set(),
                "calls": 0,
                "cost_nusd": 0,
                "paid_nusd": 0,
                "subscription_nusd": 0,
                **(
                    {k: route[k] for k in ("runner", "provider", "model", "billing")}
                    if group_by == "route"
                    else {}
                ),
                "tokens_in": 0,
                "cache_read": 0,
                "cache_write": 0,
                "tokens_out": 0,
                "minutes": 0.0,
                "api_minutes": 0.0,
            },
        )
        grow["runs"].add(r["run_id"])
        grow["calls"] += 1
        grow["cost_nusd"] += eff_cost_nusd
        grow["paid_nusd"] += eff_paid_nusd
        grow["subscription_nusd"] += eff_sub_nusd
        for tf in ("tokens_in", "cache_read", "cache_write", "tokens_out"):
            grow[tf] += int(r.get(tf) or 0)
        grow["minutes"] += float(r["seconds"] or 0) / 60
        grow["api_minutes"] += float(r.get("api_seconds") or 0) / 60

        if group_by == "model":
            mname = r["model"] or "no model"
            mday = _local_day(str(r["ts"] or ""))
            if mday:
                cell = model_days.setdefault(mname, {}).setdefault(
                    mday, {"tokens_in": 0, "tokens_out": 0, "cost_nusd": 0}
                )
                cell["tokens_in"] += int(r["tokens_in"] or 0)
                cell["tokens_out"] += int(r["tokens_out"] or 0)
                cell["cost_nusd"] += eff_cost_nusd

        # Accumulate paid breakdowns (model, runner, loop, day)
        if eff_paid_nusd:
            pkeys = {
                "model": r["model"] or "no model",
                "runner": r["runner"] or "no runner",
                "loop": r["loop"] or r["run_kind"] or r["run_id"] or "no loop",
                "day": _local_day(str(r["ts"] or "")),
            }
            for grp, key in pkeys.items():
                prow = paid_groups[grp].setdefault(
                    key, {"name": key, "cost_nusd": 0, "steps": 0, "tokens_in": 0, "tokens_out": 0}
                )
                prow["cost_nusd"] += eff_paid_nusd
                prow["steps"] += 1
                prow["tokens_in"] += int(r["tokens_in"] or 0)
                prow["tokens_out"] += int(r["tokens_out"] or 0)

    def _finish_groups(src: dict[str, dict]) -> list[dict[str, object]]:
        out = [
            {
                **{k: v for k, v in item.items() if k not in ("runs",)},
                "runs": len(item["runs"]),
                "cost_usd": item["cost_nusd"] / 1_000_000_000,
                "paid_usd": item["paid_nusd"] / 1_000_000_000,
                "subscription_usd": item["subscription_nusd"] / 1_000_000_000,
                "minutes": round(item["minutes"], 2),
                "api_minutes": round(item["api_minutes"], 2),
            }
            for item in src.values()
        ]
        return sorted(out, key=lambda item: (-int(item["cost_nusd"]), -int(item["calls"]), str(item["name"])))

    waits = dict.fromkeys(run_lines.WAIT_CAUSES, 0.0)
    run_where = "id = ?" if run_id else "started >= ?"
    run_arg = run_id if run_id else since
    for rrow in conn.execute(f"SELECT wait_minutes FROM runs WHERE {run_where}", (run_arg,)):  # noqa: S608
        try:
            recorded = json.loads(rrow["wait_minutes"] or "{}")
        except ValueError:
            continue
        if not isinstance(recorded, dict):
            continue
        for cause in waits:
            raw_wait = recorded.get(cause)
            if type(raw_wait) in (int, float) and math.isfinite(float(raw_wait)) and float(raw_wait) >= 0:
                waits[cause] += float(raw_wait)

    series: dict[str, object] = {
        "days": win_days,
        "since": since,
        "by": group_by,
        "cost_nusd": total_cost_nusd,
        "cost_usd": total_cost_nusd / 1_000_000_000,
        "total_nusd": total_paid_nusd,
        "total_usd": total_paid_nusd / 1_000_000_000,
        "paid_nusd": total_paid_nusd,
        "paid_usd": total_paid_nusd / 1_000_000_000,
        "subscription_nusd": total_sub_nusd,
        "subscription_usd": total_sub_nusd / 1_000_000_000,
        "groups": _finish_groups(grouped),
        "by_route": _finish_groups(route_groups),
        **{
            f"by_{grp}": sorted(
                (
                    {
                        "name": row["name"],
                        "cost_nusd": row["cost_nusd"],
                        "cost_usd": row["cost_nusd"] / 1_000_000_000,
                        "steps": row["steps"],
                        "tokens_in": row["tokens_in"],
                        "tokens_out": row["tokens_out"],
                    }
                    for row in rows_map.values()
                ),
                key=lambda item: (-int(item["cost_nusd"]), str(item["name"])),
            )
            for grp, rows_map in paid_groups.items()
        },
        "wait_minutes": {cause: round(minutes, 2) for cause, minutes in waits.items()},
    }
    if price_version:
        series["price_version"] = price_version
    if step_items or run_id or step:
        series["steps"] = step_items
    if group_by == "model":
        day_count = max(1, int(math.ceil(win_days)))
        first_day = datetime.now().astimezone().date() - timedelta(days=day_count - 1)
        base_days = {(first_day + timedelta(days=n)).isoformat() for n in range(day_count)}
        seen_days = {day for per in model_days.values() for day in per}
        ordered_days = sorted(base_days | seen_days)
        models_out: list[dict[str, object]] = []
        for mname, per in model_days.items():
            m_tin = sum(c["tokens_in"] for c in per.values())
            m_tout = sum(c["tokens_out"] for c in per.values())
            m_nusd = sum(c["cost_nusd"] for c in per.values())
            models_out.append({
                "model": mname,
                "tokens_in": m_tin,
                "tokens_out": m_tout,
                "cost_nusd": m_nusd,
                "dollars": round(m_nusd / 1_000_000_000, 2),
                "days": [
                    {
                        "day": day,
                        "tokens_in": per.get(day, {}).get("tokens_in", 0),
                        "tokens_out": per.get(day, {}).get("tokens_out", 0),
                        "cost_nusd": per.get(day, {}).get("cost_nusd", 0),
                        "dollars": round(per.get(day, {}).get("cost_nusd", 0) / 1_000_000_000, 2),
                    }
                    for day in ordered_days
                ],
            })
        models_out.sort(key=lambda item: (-int(item["cost_nusd"]), str(item["model"])))
        series["dates"] = ordered_days
        series["dollars"] = round(total_cost_nusd / 1_000_000_000, 2)
        series["models"] = models_out
    return series


def _outcome_bucket(status: str) -> str:
    if status in SHIPPED_STATUSES:
        return "shipped"
    if status in FAILED_STATUSES:
        return "failed"
    return "other"


def _seconds_between(started: str | None, finished: str | None) -> int | None:
    if not started or not finished:
        return None
    try:
        return max(0, int((util.parse_iso(finished) - util.parse_iso(started)).total_seconds()))
    except ValueError:
        return None


def _query_shipped(
    conn: sqlite3.Connection,
    *,
    days: float | None = None,
    since_override: str | None = None,
) -> dict[str, object]:
    if since_override is not None:
        win_days = _validate_days(days, 14.0)
        since = since_override
        first_day = util.parse_iso(since).astimezone().date()
        day_count = max(1, int(round(win_days)))
        day_keys = [(first_day + timedelta(days=n)).isoformat() for n in range(day_count)]
    else:
        win_days, day_keys, since = _day_window(days, default=14.0)

    paid_expr = "COALESCE(SUM(s.paid_nusd), 0)" if _has_money_backfill(conn) else "0"
    rows = [
        dict(r)
        for r in conn.execute(
            f"SELECT r.id, r.repo, r.status, r.started, r.finished, "  # noqa: S608
            f"(SELECT {paid_expr} FROM steps s WHERE s.run_id = r.id) AS paid_nusd "
            "FROM runs r WHERE r.kind = 'pipeline' AND r.status != 'running' AND r.started >= ? "
            "ORDER BY r.started",
            (since,),
        )
    ]

    cost_data = _query_cost(conn, days=win_days, since_override=since)
    paid_on = {str(item["name"]): int(item["cost_nusd"]) for item in cost_data["by_day"]}  # type: ignore[index]
    by_day: dict[str, dict[str, object]] = {
        d: {"day": d, "paid_nusd": paid_on.get(d, 0), "paid": paid_on.get(d, 0) / 1_000_000_000,
            "shipped": 0, "failed": 0, "other": 0}
        for d in day_keys
    }
    by_repo: dict[str, list[dict]] = defaultdict(list)
    for r in rows:
        repo_name = str(r.get("repo") or "")
        by_repo[repo_name].append(r)
        day = _local_day(str(r.get("started") or ""))
        if day in by_day:
            bucket = _outcome_bucket(str(r.get("status") or ""))
            by_day[day][bucket] = int(by_day[day][bucket]) + 1

    repos: list[dict[str, object]] = []
    for name, repo_rows in sorted(by_repo.items()):
        outcomes = Counter(_outcome_bucket(str(r.get("status") or "")) for r in repo_rows)
        shipped_n, failed_n = outcomes["shipped"], outcomes["failed"]
        durations = [sec for r in repo_rows if (sec := _seconds_between(r.get("started"), r.get("finished"))) is not None]
        repo_paid_nusd = sum(int(r.get("paid_nusd") or 0) for r in repo_rows)
        repos.append({
            "repo": name,
            "runs": len(repo_rows),
            "shipped": shipped_n,
            "failed": failed_n,
            "pass_rate": round(shipped_n / (shipped_n + failed_n), 2) if shipped_n + failed_n else None,
            "median_seconds": int(statistics.median(durations)) if durations else None,
            "paid_nusd": repo_paid_nusd,
            "paid": repo_paid_nusd / 1_000_000_000,
        })

    return {
        "days": win_days,
        "since": since,
        "by_day": list(by_day.values()),
        "repos": repos,
        "total_paid_nusd": cost_data["total_nusd"],
        "total_paid": cost_data["total_usd"],
        "by_model": cost_data["by_model"],
        "by_runner": cost_data["by_runner"],
        "by_loop": cost_data["by_loop"],
    }


def _query_flow(conn: sqlite3.Connection, *, days: float | None = None) -> dict[str, object]:
    win_days, since = _window(days)
    rows = conn.execute(
        "SELECT status, COUNT(*) AS runs, COALESCE(SUM(active_seconds), 0) AS active_seconds, "
        "COALESCE(SUM(verify_seconds), 0) AS verify_seconds, "
        "COALESCE(SUM(verify_open_seconds), 0) AS verify_open_seconds, "
        "COALESCE(SUM(repair_calls), 0) AS repair_calls "
        "FROM runs WHERE started >= ? GROUP BY status ORDER BY status",
        (since,),
    ).fetchall()
    return {
        "days": win_days,
        "since": since,
        "statuses": [
            {
                "status": str(r["status"]),
                "runs": int(r["runs"]),
                "active_seconds": round(float(r["active_seconds"]), 2),
                "verify_seconds": round(float(r["verify_seconds"]), 2),
                "verify_open_seconds": round(float(r["verify_open_seconds"]), 2),
                "repair_calls": int(r["repair_calls"]),
            }
            for r in rows
        ],
    }


def _query_needs_you(
    conn: sqlite3.Connection,
    *,
    days: float | None = None,
    since_override: str | None = None,
) -> dict[str, object]:
    if since_override is not None:
        win_days = _validate_days(days, DEFAULT_DAYS)
        since = since_override
    else:
        win_days, since = _window(days)
    pushes: Counter[str] = Counter()
    for r in conn.execute("SELECT outcome, approval FROM verdicts WHERE at >= ? AND kind = 'push'", (since,)):
        outcome = str(r["outcome"] or "")
        if outcome in ("rejected", "waiting"):
            pushes[outcome] += 1
        elif outcome in LANDED_OUTCOMES:
            pushes["auto" if r["approval"] is None else "approved"] += 1
        else:
            pushes["other"] += 1
    sent: Counter[str] = Counter()
    for r in conn.execute("SELECT sent_by FROM triage_approvals WHERE ts >= ?", (since,)):
        sent[str(r["sent_by"] or "")] += 1
    needs_info = int(
        conn.execute(
            "SELECT COUNT(*) FROM runs WHERE status = 'needs-info' AND started >= ?",
            (since,),
        ).fetchone()[0]
    )
    return {
        "days": win_days,
        "since": since,
        "pushes": {k: pushes[k] for k in ("auto", "approved", "rejected", "waiting", "other")},
        "tickets": {
            "triage": sent["triage"],
            "owner": sum(n for actor, n in sent.items() if principals.is_person(actor)),
        },
        "needs_info": needs_info,
    }


def _query_grid(conn: sqlite3.Connection, *, days: float | None = None) -> dict[str, object]:
    win_days, since = _window(days)
    if _has_money_contract(conn):
        cost_expr = "COALESCE(cost_nusd, 0)"
    elif _has_money_expand(conn):
        cost_expr = "COALESCE(cost_nusd, CAST(round(COALESCE(cost_usd, 0.0) * 1e9) AS INTEGER))"
    else:
        cost_expr = "CAST(round(COALESCE(cost_usd, 0.0) * 1e9) AS INTEGER)"
    paid_expr = "COALESCE(paid_nusd, 0)" if _has_money_backfill(conn) else "0"
    days_map: dict[str, dict[str, int]] = {}
    for r in conn.execute(
        f"SELECT substr(started, 1, 10) AS day, COUNT(*) AS runs, "  # noqa: S608
        f"SUM(CASE WHEN status IN ('pr', 'merged', 'done') THEN 1 ELSE 0 END) AS shipped, "
        f"SUM(CASE WHEN status IN ('failed', 'rejected', 'interrupted') THEN 1 ELSE 0 END) AS failed, "
        f"COALESCE(SUM({cost_expr}), 0) AS cost_nusd "
        "FROM runs WHERE started >= ? GROUP BY substr(started, 1, 10) ORDER BY day",
        (since,),
    ):
        days_map[str(r["day"])] = {
            "runs": int(r["runs"]),
            "shipped": int(r["shipped"]),
            "failed": int(r["failed"]),
            "cost_nusd": int(r["cost_nusd"]),
            "steps": 0,
            "paid_nusd": 0,
        }
    for s in conn.execute(
        f"SELECT substr(ts, 1, 10) AS day, COUNT(*) AS steps, COALESCE(SUM({paid_expr}), 0) AS paid_nusd "  # noqa: S608
        "FROM steps WHERE ts >= ? GROUP BY substr(ts, 1, 10) ORDER BY day",
        (since,),
    ):
        entry = days_map.setdefault(
            str(s["day"]), {"runs": 0, "shipped": 0, "failed": 0, "cost_nusd": 0, "steps": 0, "paid_nusd": 0}
        )
        entry["steps"] = int(s["steps"])
        entry["paid_nusd"] = int(s["paid_nusd"])
    return {
        "days": win_days,
        "since": since,
        "cells": [
            {
                "day": day,
                **vals,
                "cost_usd": vals["cost_nusd"] / 1_000_000_000,
                "paid_usd": vals["paid_nusd"] / 1_000_000_000,
            }
            for day, vals in sorted(days_map.items())
        ],
    }


def _query_burnup(conn: sqlite3.Connection, *, days: float | None = None) -> dict[str, object]:
    win_days, since = _window(days)
    opened: Counter[str] = Counter()
    closed: Counter[str] = Counter()
    for r in conn.execute("SELECT substr(created, 1, 10) AS day, COUNT(*) AS n FROM tasks WHERE created >= ? GROUP BY 1", (since,)):
        if r["day"]:
            opened[str(r["day"])] += int(r["n"])
    for r in conn.execute(
        "SELECT substr(updated, 1, 10) AS day, COUNT(*) AS n FROM tasks "
        "WHERE state = 'done' AND updated >= ? GROUP BY 1",
        (since,),
    ):
        if r["day"]:
            closed[str(r["day"])] += int(r["n"])
    all_days = sorted(opened.keys() | closed.keys())
    cum_open = 0
    cum_done = 0
    points: list[dict[str, object]] = []
    for day in all_days:
        cum_open += opened[day]
        cum_done += closed[day]
        points.append({"day": day, "opened": opened[day], "done": closed[day],
                       "total_opened": cum_open, "total_done": cum_done})
    return {"days": win_days, "since": since, "points": points}


def _query_evals(
    conn: sqlite3.Connection,
    *,
    days: float | None = None,
    since_override: str | None = None,
) -> dict[str, object]:
    if since_override is not None:
        win_days = _validate_days(days, 14.0)
        since = since_override
    else:
        win_days, since = _window(14.0 if days is None else days)
    if _has_money_contract(conn):
        cost_expr = "COALESCE(cost_nusd, 0)"
    elif _has_money_expand(conn):
        cost_expr = "COALESCE(cost_nusd, CAST(round(COALESCE(cost_usd, 0.0) * 1e9) AS INTEGER))"
    else:
        cost_expr = "CAST(round(COALESCE(cost_usd, 0.0) * 1e9) AS INTEGER)"
    rows = conn.execute(
        f"SELECT repo, COUNT(*) AS tasks, COALESCE(SUM(passed), 0) AS passed, "  # noqa: S608
        f"COALESCE(SUM({cost_expr}), 0) AS cost_nusd, MAX(ts) AS last "
        "FROM evals WHERE ts >= ? AND source = ? GROUP BY repo ORDER BY repo",
        (since, BASELINE_EVAL_SOURCE),
    ).fetchall()
    return {
        "days": win_days,
        "since": since,
        "repos": [
            {
                "repo": str(r["repo"] or ""),
                "tasks": int(r["tasks"]),
                "passed": int(r["passed"]),
                "pass_rate": round(int(r["passed"]) / int(r["tasks"]), 2) if int(r["tasks"]) else None,
                "cost_nusd": int(r["cost_nusd"]),
                "cost_usd": int(r["cost_nusd"]) / 1_000_000_000,
                "last": str(r["last"] or ""),
            }
            for r in rows
        ],
    }


def _safe_json_dict(raw: object) -> dict:
    if not raw or not isinstance(raw, str):
        return {}
    try:
        parsed = json.loads(raw)
    except ValueError:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _query_jev(conn: sqlite3.Connection, *, days: float | None = None) -> dict[str, object]:
    win_days, since = _window(days)
    cfg = config.load_or_problem()[0]
    rows = [
        {**dict(r), "answers": _safe_json_dict(r["answers"])}
        for r in conn.execute("SELECT * FROM verdicts WHERE at >= ? ORDER BY at", (since,))
    ]
    kinds: dict[str, dict] = {}
    questions: dict[str, dict] = {}
    near: list[dict] = []
    close: list[dict] = []
    for r in rows:
        k = kinds.setdefault(r["kind"], {"verdicts": 0, "held": 0, "outcomes": Counter()})
        k["verdicts"] += 1
        k["held"] += bool(r["held"])
        k["outcomes"][r["outcome"] or "open"] += 1
        for name, score in r["answers"].items():
            q = questions.setdefault(f"{r['kind']} {name}", {"asked": 0, "held": 0, "outcomes": Counter()})
            q["asked"] += 1
            if jev_verdicts.holds(score):
                q["held"] += 1
                q["outcomes"][r["outcome"] or "open"] += 1
                if jev_verdicts.distance(score) < jev_verdicts.NEAR:
                    close.append(jev_verdicts.scored_row(r, name, score))
            elif jev_verdicts.distance(score) <= jev_verdicts.NEAR:
                near.append(jev_verdicts.scored_row(r, name, score))
    landed = {r["sha"]: r for r in rows if r["sha"]}
    reverts = jev_verdicts.reverted_shas(cfg, since) if landed else {}
    reverted = [
        {
            "run_id": r["run_id"],
            "loop": r["loop"] or "",
            "about": r["about"] or "",
            "sha": full,
            "approval": r["approval"],
            "reverted_by": by,
        }
        for sha, by in reverts.items()
        for full, r in landed.items()
        if full.startswith(sha)
    ]
    held_by_jev = {r["run_id"] for r in rows if r["outcome"] == "rejected" and r["held"]}
    cleared: dict[str, dict] = {}
    for r in rows:
        if r["outcome"] != "rejected" or r["run_id"] in held_by_jev:
            continue
        x = cleared.setdefault(
            r["run_id"],
            {
                "run_id": r["run_id"],
                "loop": r["loop"] or "",
                "about": r["about"] or "",
                "approval": r["approval"],
                "sha": r["sha"] or "",
                "closest": None,
            },
        )
        for name, score in r["answers"].items():
            if x["closest"] is None or jev_verdicts.distance(score) < x["closest"]["distance"]:
                x["closest"] = jev_verdicts.scored_row(r, name, score) | {
                    "distance": round(jev_verdicts.distance(score), 4)
                }

    if _has_money_contract(conn):
        cost_expr = "COALESCE(cost_nusd, 0)"
    elif _has_money_expand(conn):
        cost_expr = "COALESCE(cost_nusd, CAST(round(COALESCE(cost_usd, 0.0) * 1e9) AS INTEGER))"
    else:
        cost_expr = "CAST(round(COALESCE(cost_usd, 0.0) * 1e9) AS INTEGER)"
    jev_cost_nusd = int(
        conn.execute(
            f"SELECT COALESCE(SUM({cost_expr}), 0) FROM steps WHERE runner = 'jev' AND ts >= ?",  # noqa: S608
            (since,),
        ).fetchone()[0]
    )
    return {
        "since": since,
        "days": win_days,
        "cost_nusd": jev_cost_nusd,
        "cost_usd": jev_cost_nusd / 1_000_000_000,
        "kinds": {k: {**v, "outcomes": dict(v["outcomes"])} for k, v in sorted(kinds.items())},
        "questions": {k: {**v, "outcomes": dict(v["outcomes"])} for k, v in sorted(questions.items())},
        "close_holds": sorted(close, key=lambda x: (x["kind"], x["question"], x["p"])),
        "near_misses": sorted(near, key=lambda x: (x["kind"], x["question"], x["p"])),
        "reverted": reverted,
        "cleared_rejected": list(cleared.values()),
    }


def _percentile(sorted_vals: Sequence[float], pct: float) -> float:
    if isinstance(pct, bool) or not isinstance(pct, (int, float)) or not math.isfinite(float(pct)) or not 0.0 <= float(pct) <= 1.0:
        raise ValueError(f"pct must be in [0, 1], not {pct!r}")
    clean = [
        float(v)
        for v in sorted_vals
        if isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(float(v))
    ]
    if not clean:
        return 0.0
    if len(clean) == 1:
        return round(clean[0], 2)
    pos = (len(clean) - 1) * float(pct)
    lo = int(pos)
    hi = min(lo + 1, len(clean) - 1)
    frac = pos - lo
    return round(clean[lo] + (clean[hi] - clean[lo]) * frac, 2)


def _day_window(days: float | None, default: float = 14.0) -> tuple[float, list[str], str]:
    win_days = _validate_days(days, default)
    day_count = max(1, int(math.ceil(win_days)))
    try:
        first_day = datetime.now().astimezone().date() - timedelta(days=day_count - 1)
        day_keys = [(first_day + timedelta(days=n)).isoformat() for n in range(day_count)]
        since = util.iso(datetime.combine(first_day, time.min).astimezone().astimezone(UTC))
    except OverflowError as exc:
        raise ValueError(f"cannot look back {win_days:g} days: {exc}") from exc
    return win_days, day_keys, since


def shipped_by_line(conn: sqlite3.Connection, *, days: float | None = 14.0) -> dict[str, object]:
    win_days, day_keys, since = _day_window(days, default=14.0)
    rows = conn.execute(
        "WITH done_events AS ("
        "  SELECT CASE "
        "    WHEN e.subject LIKE 'task:T-%' THEN CAST(substr(e.subject, 8) AS INTEGER) "
        "    WHEN e.subject LIKE 'task:%' THEN CAST(substr(e.subject, 6) AS INTEGER) "
        "  END AS task_id, MIN(e.at) AS done_at "
        "  FROM events_log e "
        "  WHERE e.kind IN ('task.created', 'task.changed') "
        "    AND e.subject LIKE 'task:%' "
        "    AND COALESCE(json_extract(e.data, '$.fields.state.new'), json_extract(e.data, '$.state')) = 'done' "
        "  GROUP BY 1"
        "), task_done AS ("
        "  SELECT COALESCE("
        "    NULLIF(t.line, ''), "
        "    (SELECT l2.id FROM lines l2 WHERE l2.repo = t.repo AND l2.kind = 'pipeline' AND l2.archived = 0 "
        "     ORDER BY (l2.rank IS NULL), l2.rank, l2.id LIMIT 1), "
        "    NULLIF(t.repo, ''), 'unassigned'"
        "  ) AS line_id, "
        "  COALESCE(de.done_at, CASE WHEN t.state = 'done' THEN t.updated END) AS done_at "
        "  FROM tasks t LEFT JOIN done_events de ON de.task_id = t.id "
        "  WHERE COALESCE(de.done_at, CASE WHEN t.state = 'done' THEN t.updated END) >= ?"
        ") "
        "SELECT l.id AS line_id, td.done_at "
        "FROM lines l LEFT JOIN task_done td ON td.line_id = l.id "
        "WHERE l.archived = 0 "
        "UNION ALL "
        "SELECT td.line_id, td.done_at "
        "FROM task_done td "
        "WHERE NOT EXISTS (SELECT 1 FROM lines l WHERE l.id = td.line_id AND l.archived = 0) "
        "ORDER BY line_id, done_at",
        (since,),
    ).fetchall()

    day_set = set(day_keys)
    counts_by_line: dict[str, Counter[str]] = {}
    for r in rows:
        lid = str(r["line_id"] or "")
        if not lid:
            continue
        bucket = counts_by_line.setdefault(lid, Counter())
        done_at = r["done_at"]
        if done_at:
            day = _local_day(str(done_at))
            if day in day_set:
                bucket[day] += 1

    lines_out: dict[str, dict[str, object]] = {}
    for lid in sorted(counts_by_line):
        counts = [counts_by_line[lid].get(d, 0) for d in day_keys]
        ordered = sorted(counts)
        lines_out[lid] = {
            "counts": counts,
            "band": {
                "median": _percentile(ordered, 0.50),
                "p10": _percentile(ordered, 0.10),
                "p90": _percentile(ordered, 0.90),
            },
        }
    return {
        "days": win_days,
        "since": since,
        "by": "line",
        "dates": day_keys,
        "lines": lines_out,
    }


def _cycle_stats(
    day_keys: list[str],
    per_day: dict[str, list[float]],
) -> tuple[list[float | None], list[float | None], dict[str, float | None]]:
    medians: list[float | None] = []
    p90s: list[float | None] = []
    all_medians: list[float] = []
    for d in day_keys:
        vals = sorted(per_day.get(d, ()))
        if not vals:
            medians.append(None)
            p90s.append(None)
        else:
            med = _percentile(vals, 0.50)
            p90 = _percentile(vals, 0.90)
            medians.append(med)
            p90s.append(p90)
            all_medians.append(med)
    ordered = sorted(all_medians)
    band: dict[str, float | None] = (
        {
            "median": _percentile(ordered, 0.50),
            "p10": _percentile(ordered, 0.10),
            "p90": _percentile(ordered, 0.90),
        }
        if ordered
        else {"median": None, "p10": None, "p90": None}
    )
    return medians, p90s, band


def _query_cycle(
    conn: sqlite3.Connection,
    *,
    days: float | None = None,
    by: str | None = None,
) -> dict[str, object]:
    if by not in (None, "line"):
        raise ValidationError(f"cannot group cycle by {by}; pick line")
    win_days, day_keys, since = _day_window(days, default=14.0)
    rows = conn.execute(
        "WITH state_events AS ("
        "  SELECT CASE "
        "    WHEN e.subject LIKE 'task:T-%' THEN CAST(substr(e.subject, 8) AS INTEGER) "
        "    WHEN e.subject LIKE 'task:%' THEN CAST(substr(e.subject, 6) AS INTEGER) "
        "  END AS task_id, e.at, "
        "  COALESCE(json_extract(e.data, '$.fields.state.new'), json_extract(e.data, '$.state')) AS new_state "
        "  FROM events_log e "
        "  WHERE e.kind IN ('task.created', 'task.changed') "
        "    AND e.subject LIKE 'task:%' "
        "    AND COALESCE(json_extract(e.data, '$.fields.state.new'), json_extract(e.data, '$.state')) IN ('ready', 'done')"
        "), task_spans AS ("
        "  SELECT se.task_id, "
        "    MIN(CASE WHEN se.new_state = 'ready' THEN se.at END) AS ready_at, "
        "    MIN(CASE WHEN se.new_state = 'done' THEN se.at END) AS done_at "
        "  FROM state_events se "
        "  GROUP BY se.task_id "
        "  HAVING ready_at IS NOT NULL AND done_at IS NOT NULL AND done_at >= ?"
        ") "
        "SELECT COALESCE("
        "  NULLIF(t.line, ''), "
        "  (SELECT l2.id FROM lines l2 WHERE l2.repo = t.repo AND l2.kind = 'pipeline' AND l2.archived = 0 "
        "   ORDER BY (l2.rank IS NULL), l2.rank, l2.id LIMIT 1), "
        "  NULLIF(t.repo, ''), 'unassigned'"
        ") AS line_id, ts.ready_at, ts.done_at "
        "FROM task_spans ts JOIN tasks t ON t.id = ts.task_id "
        "UNION ALL "
        "SELECT l.id AS line_id, NULL AS ready_at, NULL AS done_at "
        "FROM lines l WHERE l.archived = 0 "
        "ORDER BY line_id, done_at",
        (since,),
    ).fetchall()

    day_set = set(day_keys)
    overall: dict[str, list[float]] = defaultdict(list)
    by_line: dict[str, dict[str, list[float]]] = {}
    for r in rows:
        lid = str(r["line_id"] or "")
        if lid:
            by_line.setdefault(lid, defaultdict(list))
        ready_at = r["ready_at"]
        done_at = r["done_at"]
        if not ready_at or not done_at:
            continue
        try:
            ready_dt = util.parse_iso(str(ready_at))
            done_dt = util.parse_iso(str(done_at))
            if ready_dt.tzinfo is None:
                ready_dt = ready_dt.replace(tzinfo=UTC)
            if done_dt.tzinfo is None:
                done_dt = done_dt.replace(tzinfo=UTC)
            hours = (done_dt - ready_dt).total_seconds() / 3600.0
        except (ValueError, TypeError):
            continue
        if hours < 0:
            continue
        day = _local_day(str(done_at))
        if day not in day_set:
            continue
        overall[day].append(hours)
        if lid:
            by_line[lid][day].append(hours)

    medians, p90s, band = _cycle_stats(day_keys, overall)
    result: dict[str, object] = {
        "days": win_days,
        "since": since,
        "by": by,
        "unit": "hours",
        "dates": day_keys,
        "median": medians,
        "p90": p90s,
        "band": band,
    }
    if by == "line":
        lines_out: dict[str, dict[str, object]] = {}
        for lid in sorted(by_line):
            lmed, lp90, lband = _cycle_stats(day_keys, by_line[lid])
            lines_out[lid] = {"median": lmed, "p90": lp90, "band": lband}
        result["lines"] = lines_out
    return result


def _query_faults(
    conn: sqlite3.Connection,
    *,
    days: float | None = None,
    by: str | None = None,
) -> dict[str, object]:
    if by not in (None, "line"):
        raise ValidationError(f"cannot group faults by {by}; pick line")
    win_days, day_keys, since = _day_window(days, default=14.0)
    rows = conn.execute(
        "WITH fault_steps AS ("
        "  SELECT COALESCE("
        "    NULLIF(r.line, ''), "
        "    NULLIF(t.line, ''), "
        "    (SELECT l2.id FROM lines l2 WHERE l2.repo = r.repo AND l2.kind = 'pipeline' AND l2.archived = 0 "
        "     ORDER BY (l2.rank IS NULL), l2.rank, l2.id LIMIT 1), "
        "    NULLIF(r.repo, ''), 'unassigned'"
        "  ) AS line_id, COALESCE(NULLIF(s.ts, ''), s.queued_at) AS at_ts "
        "  FROM steps s "
        "  LEFT JOIN runs r ON r.id = s.run_id "
        "  LEFT JOIN tasks t ON t.id = r.task_id "
        "  WHERE COALESCE(NULLIF(s.status, ''), CASE WHEN s.ok = 1 THEN 'done' ELSE 'fault' END) = 'fault' "
        "    AND COALESCE(NULLIF(s.ts, ''), s.queued_at) >= ?"
        ") "
        "SELECT l.id AS line_id, fs.at_ts "
        "FROM lines l LEFT JOIN fault_steps fs ON fs.line_id = l.id "
        "WHERE l.archived = 0 "
        "UNION ALL "
        "SELECT fs.line_id, fs.at_ts "
        "FROM fault_steps fs "
        "WHERE NOT EXISTS (SELECT 1 FROM lines l WHERE l.id = fs.line_id AND l.archived = 0) "
        "ORDER BY line_id, at_ts",
        (since,),
    ).fetchall()

    day_set = set(day_keys)
    total_by_day: Counter[str] = Counter()
    line_counts: dict[str, Counter[str]] = {}
    for r in rows:
        lid = str(r["line_id"] or "")
        if lid:
            line_counts.setdefault(lid, Counter())
        at_ts = r["at_ts"]
        if at_ts:
            day = _local_day(str(at_ts))
            if day in day_set:
                total_by_day[day] += 1
                if lid:
                    line_counts[lid][day] += 1

    counts = [total_by_day.get(d, 0) for d in day_keys]
    result: dict[str, object] = {
        "days": win_days,
        "since": since,
        "by": by,
        "dates": day_keys,
        "counts": counts,
        "total": sum(counts),
    }
    if by == "line":
        lines_out: dict[str, dict[str, object]] = {}
        for lid in sorted(line_counts):
            lcounts = [line_counts[lid].get(d, 0) for d in day_keys]
            lines_out[lid] = {"counts": lcounts, "total": sum(lcounts)}
        result["lines"] = lines_out
    return result


def _query_step_grid(
    conn: sqlite3.Connection,
    *,
    adw_name: str,
    days: float | None = None,
) -> dict[str, object]:
    from . import floor as floor_mod

    win_days = _validate_days(days, 30.0)
    adw_rows = conn.execute(
        "SELECT DISTINCT adw FROM runs WHERE COALESCE(adw, '') != '' AND kind = 'pipeline' ORDER BY adw"
    ).fetchall()
    adws = [str(r["adw"]) for r in adw_rows]
    chosen = adw_name or (adws[0] if adws else "feature")
    if chosen and chosen not in adws:
        adws = [chosen, *adws]
    run_rows = conn.execute(
        "SELECT id, status, started, adw FROM runs "
        "WHERE kind = 'pipeline' AND COALESCE(dry_run, 0) = 0 "
        "  AND (? = '' OR adw = ? OR (COALESCE(adw, '') = '' AND ? = 'feature')) "
        "ORDER BY started DESC, id DESC LIMIT 12",
        (chosen, chosen, chosen),
    ).fetchall()
    run_list = list(reversed([dict(r) for r in run_rows]))
    rids = [str(r["id"]) for r in run_list]
    step_rows: list[dict[str, object]] = []
    if rids:
        marks = ",".join("?" for _ in rids)
        step_rows = [
            dict(r)
            for r in conn.execute(
                f"SELECT id, run_id, step, node, try, status, ok FROM steps WHERE run_id IN ({marks}) ORDER BY id ASC",  # noqa: S608
                tuple(rids),
            ).fetchall()
        ]
    steps_order = floor_mod.adw_station_names(chosen)
    seen_steps = set(steps_order)
    for s in step_rows:
        node = str(s.get("node") or s.get("step") or "").strip()
        if node and node not in seen_steps:
            seen_steps.add(node)
            steps_order.append(node)
    by_run: dict[str, dict[str, str]] = {}
    for s in step_rows:
        rid = str(s["run_id"])
        node = str(s.get("node") or s.get("step") or "").strip()
        if not node:
            continue
        raw_status = str(s.get("status") or "")
        if not raw_status:
            raw_status = "done" if s.get("ok") else "fault"
        cell = "fault" if raw_status == "fault" else ("needs-you" if raw_status == "waiting" else "ok")
        by_run.setdefault(rid, {})[node] = cell
    runs_out: list[dict[str, object]] = []
    for r in run_list:
        rid = str(r["id"])
        rmap = by_run.get(rid, {})
        cells = {step_name: rmap.get(step_name, "skipped") for step_name in steps_order}
        runs_out.append({
            "run": rid,
            "status": str(r.get("status") or ""),
            "started": str(r.get("started") or ""),
            "cells": cells,
        })
    return {
        "days": win_days,
        "adw": chosen,
        "adws": adws,
        "steps": steps_order,
        "runs": runs_out,
    }


def insights_screen(conn: sqlite3.Connection, *, days: float | None = 30.0) -> dict[str, object]:
    cfg = config.load_or_problem()[0]
    now_dt = util.now()
    win_days, day_keys, _ = _day_window(days, default=30.0)
    limits = attention._resolve_thresholds(cfg)
    standing_limit = int(limits.get("standingLimit", 10))
    standing_aim = int(limits.get("standingAim", 5))
    budget_per_day = max(1, standing_aim + 1)

    local_today = datetime.now().astimezone().date()
    month_start_local = local_today.replace(day=1)
    month_since = util.iso(datetime.combine(month_start_local, time.min).astimezone().astimezone(UTC))
    if _has_money_contract(conn):
        cost_expr = "COALESCE(cost_nusd, 0)"
    elif _has_money_expand(conn):
        cost_expr = "COALESCE(cost_nusd, CAST(round(COALESCE(cost_usd, 0.0) * 1e9) AS INTEGER))"
    else:
        cost_expr = "CAST(round(COALESCE(cost_usd, 0.0) * 1e9) AS INTEGER)"
    mtd_nusd = int(
        conn.execute(
            f"SELECT COALESCE(SUM({cost_expr}), 0) FROM steps WHERE ts >= ?",  # noqa: S608
            (month_since,),
        ).fetchone()[0]
    )
    raw_budget = cfg.daily_budget_usd
    if (
        isinstance(raw_budget, (int, float))
        and not isinstance(raw_budget, bool)
        and math.isfinite(float(raw_budget))
        and float(raw_budget) > 0
    ):
        daily_budget = float(raw_budget)
        month_budget = round(daily_budget * 30.0, 2)
    else:
        daily_budget = 120.0
        month_budget = 2400.0

    raised_counts: Counter[str] = Counter()
    standing_counts = dict.fromkeys(day_keys, 0)
    if inbox_store.available(conn):
        inbox_rows = conn.execute("SELECT raised, resolved, state FROM inbox").fetchall()
        day_set = set(day_keys)
        for row in inbox_rows:
            rday = _local_day(str(row["raised"] or ""))
            if not rday:
                continue
            if rday in day_set:
                raised_counts[rday] += 1
            res_day = _local_day(str(row["resolved"] or "")) if row["resolved"] else ""
            for d in day_keys:
                if rday <= d and (not res_day or res_day > d):
                    standing_counts[d] += 1

    raised_per_day = [raised_counts.get(d, 0) for d in day_keys]
    standing_end_of_day = [standing_counts.get(d, 0) for d in day_keys]

    _, _, since_14d = _day_window(14.0, default=14.0)
    intake_n = int(conn.execute("SELECT COUNT(*) FROM tasks WHERE created >= ?", (since_14d,)).fetchone()[0])
    task_n = int(
        conn.execute("SELECT COUNT(*) FROM tasks WHERE created >= ? AND state != 'intake'", (since_14d,)).fetchone()[0]
    )
    run_n = int(
        conn.execute(
            "SELECT COUNT(*) FROM runs WHERE kind = 'pipeline' AND COALESCE(dry_run, 0) = 0 AND started >= ?",
            (since_14d,),
        ).fetchone()[0]
    )
    pr_n = int(
        conn.execute(
            "SELECT COUNT(*) FROM runs WHERE kind = 'pipeline' AND COALESCE(dry_run, 0) = 0 "
            "AND started >= ? AND status IN ('pr', 'merged', 'done')",
            (since_14d,),
        ).fetchone()[0]
    )
    merged_n = int(
        conn.execute(
            "SELECT COUNT(*) FROM runs WHERE kind = 'pipeline' AND COALESCE(dry_run, 0) = 0 "
            "AND started >= ? AND status IN ('merged', 'done')",
            (since_14d,),
        ).fetchone()[0]
    )

    adw_rows = conn.execute(
        "SELECT DISTINCT adw FROM runs WHERE COALESCE(adw, '') != '' AND kind = 'pipeline' ORDER BY adw"
    ).fetchall()
    adws = [str(r["adw"]) for r in adw_rows]
    default_adw = adws[0] if adws else "feature"
    if default_adw not in adws:
        adws = [default_adw, *adws]

    return {
        "now": util.iso(now_dt),
        "days": win_days,
        "dates": day_keys,
        "handledWithoutYouPct": attention.handled_without_you_pct(conn, now=now_dt),
        "monthToDateNusd": mtd_nusd,
        "monthToDateUsd": round(mtd_nusd / 1_000_000_000, 2),
        "budgetDailyUsd": round(daily_budget, 2),
        "budgetMonthUsd": round(month_budget, 2),
        "needsYou": {
            "budgetPerDay": budget_per_day,
            "standingLimit": standing_limit,
            "standingAim": standing_aim,
            "raisedToday": raised_per_day[-1] if raised_per_day else 0,
            "standingToday": standing_end_of_day[-1] if standing_end_of_day else 0,
            "dates": day_keys,
            "raisedPerDay": raised_per_day,
            "standingEndOfDay": standing_end_of_day,
        },
        "flow": [
            {"stage": "intake", "count": intake_n},
            {"stage": "task", "count": task_n},
            {"stage": "run", "count": run_n},
            {"stage": "PR", "count": pr_n},
            {"stage": "merged", "count": merged_n},
        ],
        "adws": adws,
        "defaultAdw": default_adw,
    }


def query(
    chart: str,
    *,
    days: float | None = None,
    by: str | None = None,
    min_seq: int | None = None,
    price_version: str | None = None,
    run_id: str | None = None,
    step: str | None = None,
    adw: str | None = None,
    since_override: str | None = None,
    conn: sqlite3.Connection | None = None,
) -> tuple[dict[str, object], str]:
    if chart not in CHARTS:
        raise ValueError(f"unknown insight chart {chart!r}; pick one of {', '.join(CHARTS)}")
    if min_seq is not None and (type(min_seq) is not int or min_seq < 0):
        raise ValueError(f"min_seq must be a nonnegative integer, not {min_seq!r}")
    if conn is None:
        with foundation.one_read() as read_conn:
            return query(
                chart,
                days=days,
                by=by,
                min_seq=min_seq,
                price_version=price_version,
                run_id=run_id,
                step=step,
                adw=adw,
                since_override=since_override,
                conn=read_conn,
            )

    if chart == "cost":
        series = _query_cost(
            conn,
            days=days,
            since_override=since_override,
            by=by,
            price_version=price_version,
            run_id=run_id,
            step=step,
        )
    elif chart == "shipped":
        if by is None:
            series = _query_shipped(conn, days=days, since_override=since_override)
        elif by == "line":
            series = shipped_by_line(conn, days=days)
        else:
            raise ValidationError(f"cannot group shipped by {by}; pick line")
    elif chart == "cycle":
        series = _query_cycle(conn, days=days, by=by)
    elif chart == "faults":
        series = _query_faults(conn, days=days, by=by)
    elif chart == "grid":
        if by is not None:
            raise ValidationError(f"cannot group grid by {by}")
        series = _query_step_grid(conn, adw_name=adw, days=days) if adw is not None else _query_grid(conn, days=days)
    elif chart == "flow":
        if by is not None:
            raise ValidationError(f"cannot group flow by {by}")
        series = _query_flow(conn, days=days)
    elif chart == "needs-you":
        if by is not None:
            raise ValidationError(f"cannot group needs-you by {by}")
        series = _query_needs_you(conn, days=days, since_override=since_override)
    elif chart == "burnup":
        if by is not None:
            raise ValidationError(f"cannot group burnup by {by}")
        series = _query_burnup(conn, days=days)
    elif chart == "evals":
        if by is not None:
            raise ValidationError(f"cannot group evals by {by}")
        series = _query_evals(conn, days=days, since_override=since_override)
    else:
        if by is not None:
            raise ValidationError(f"cannot group jev by {by}")
        series = _query_jev(conn, days=days)

    derived_seq, stale = _coverage_state(conn, chart, min_seq=min_seq)
    payload: dict[str, object] = {
        "chart": chart,
        "series": series,
        "derived_seq": derived_seq,
        "stale": stale,
    }
    stable_series = {k: v for k, v in series.items() if k != "since"}
    stable_payload = {**payload, "series": stable_series}
    validator = "stable:" + hashlib.sha256(
        json.dumps(stable_payload, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")
    ).hexdigest()
    return payload, validator
