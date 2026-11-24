"""Native durable-run exposure reservations on the caller's SQLite transaction.

Integer amounts have an explicit currency and decimal scale. Reservation and
attempt admission share Store.transaction's BEGIN IMMEDIATE writer boundary.
This is admission accounting, not proof that an external provider stops billing;
a paid executor still needs a qualified bounded lifecycle before activation.
"""
from __future__ import annotations

import json
import sqlite3
import time

from pydantic import ValidationError

from .canonical import canonical_bytes, sha256_bytes
from .contracts import RunBudgetAccountV1, RunBudgetBindingV1, RunBudgetLiabilitiesV1, RunBudgetLiabilityStateV1, RunBudgetQuoteV1, RunBudgetSettlementV1

TABLES = ("run_budget_accounts", "run_budget_bindings", "run_budget_reservations")
DDL = """
CREATE TABLE IF NOT EXISTS run_budget_accounts(
    account_key TEXT PRIMARY KEY,
    currency TEXT NOT NULL,
    decimal_places INTEGER NOT NULL CHECK(decimal_places BETWEEN 0 AND 12),
    limit_units INTEGER NOT NULL CHECK(limit_units >= 0),
    request_json TEXT NOT NULL CHECK(json_valid(request_json)),
    request_sha256 TEXT NOT NULL
) STRICT;
CREATE TABLE IF NOT EXISTS run_budget_bindings(
    run_id TEXT PRIMARY KEY REFERENCES runs(run_id),
    account_key TEXT NOT NULL REFERENCES run_budget_accounts(account_key),
    request_json TEXT NOT NULL CHECK(json_valid(request_json)),
    request_sha256 TEXT NOT NULL
) STRICT;
CREATE TABLE IF NOT EXISTS run_budget_reservations(
    attempt_id TEXT PRIMARY KEY REFERENCES run_attempts(attempt_id),
    run_id TEXT NOT NULL REFERENCES runs(run_id),
    account_key TEXT NOT NULL REFERENCES run_budget_accounts(account_key),
    binding_sha256 TEXT NOT NULL,
    quote_json TEXT NOT NULL CHECK(json_valid(quote_json)),
    liabilities_json TEXT NOT NULL CHECK(json_valid(liabilities_json))
) STRICT;
CREATE INDEX IF NOT EXISTS run_budget_reservations_account ON run_budget_reservations(account_key);
CREATE INDEX IF NOT EXISTS run_budget_reservations_run ON run_budget_reservations(run_id);
"""


class BudgetRefused(RuntimeError):
    """Missing, stale, ambiguous or excessive exposure prevents admission."""


def _writer(conn: sqlite3.Connection) -> None:
    if not conn.in_transaction:
        raise BudgetRefused("budget mutation requires the native caller-owned writer transaction")


def _encoded(value) -> tuple[str, str]:
    raw = canonical_bytes(value.model_dump(mode="json"))
    return raw.decode(), sha256_bytes(raw)


def _checked_json(row, column="request_json", digest_column="request_sha256"):
    raw = row[column].encode()
    if sha256_bytes(raw) != row[digest_column]:
        raise BudgetRefused("stored budget request identity changed")
    return json.loads(raw)


def _account(conn, key):
    row = conn.execute("SELECT * FROM run_budget_accounts WHERE account_key=?", (key,)).fetchone()
    if row is None:
        raise BudgetRefused("budget account is unavailable")
    value = RunBudgetAccountV1.model_validate(_checked_json(row))
    if (value.account_key, value.currency, value.decimal_places, value.limit_units) != (
        row["account_key"], row["currency"], row["decimal_places"], row["limit_units"]
    ):
        raise BudgetRefused("budget account projection disagrees with its bound request")
    return row, value


def _binding(conn, run_id):
    row = conn.execute("SELECT * FROM run_budget_bindings WHERE run_id=?", (run_id,)).fetchone()
    if row is None:
        return None, None
    value = RunBudgetBindingV1.model_validate(_checked_json(row))
    if value.account_key != row["account_key"]:
        raise BudgetRefused("budget binding account disagrees with its bound request")
    return row, value


def _settled_charges(conn, attempt_id):
    charges = {}
    for event in conn.execute(
        "SELECT payload_json,payload_sha256 FROM events "
        "WHERE subject_type='run-budget-reservation' AND subject_id=? "
        "AND event_type='durable-run-budget.settled' ORDER BY seq",
        (attempt_id,),
    ):
        payload = _checked_json(event, "payload_json", "payload_sha256")
        if not isinstance(payload, dict) or payload.get("attempt_id") != attempt_id:
            raise BudgetRefused("stored settlement event disagrees with its native attempt")
        try:
            request = RunBudgetSettlementV1.model_validate(payload.get("request"))
        except ValidationError as error:
            raise BudgetRefused("stored settlement event is malformed") from error
        _, previous_digest = charges.get(request.component, (None, None))
        if request.expected_previous_sha256 != previous_digest:
            raise BudgetRefused("stored settlement history disagrees with its predecessor")
        _, digest = _encoded(request)
        charges[request.component] = (request.charged_units, digest)
    return charges


def _states(conn, row):
    values = json.loads(row["liabilities_json"])
    if not isinstance(values, dict) or set(values) != set(RunBudgetLiabilitiesV1.model_fields):
        raise BudgetRefused("stored liability component coverage changed")
    try:
        states = {key: RunBudgetLiabilityStateV1.model_validate(value) for key, value in values.items()}
    except ValidationError as error:
        raise BudgetRefused("stored liability state is malformed") from error
    try:
        quote = RunBudgetQuoteV1.model_validate_json(row["quote_json"])
    except ValidationError as error:
        raise BudgetRefused("stored reservation quote is malformed") from error
    # The attempt's quote remains authoritative for its maxima after renewal
    # or expiration. Settlement may change the charge, never those maxima.
    if {key: state.maximum_units for key, state in states.items()} != quote.liabilities.model_dump():
        raise BudgetRefused("stored liability maxima disagree with the reserved quote")
    recorded_charges = {key: (state.charged_units, state.settlement_sha256)
                        for key, state in states.items() if state.settlement_sha256 is not None}
    if recorded_charges != _settled_charges(conn, row["attempt_id"]):
        raise BudgetRefused("stored liability charges disagree with accepted settlement history")
    return states


def _wire_totals(values):
    # Computed totals may exceed int64 after genuine provider overruns. They
    # remain exact decimal strings even then; do not clamp or overflow them.
    return {key: str(value) if key.endswith("_units") else value for key, value in values.items()}


def _exposure(conn, *, account_key=None, run_id=None) -> dict[str, int]:
    # Python integer addition avoids SQLite SUM overflow when actual bills
    # exceed a reservation/cap. Record overruns rather than losing their facts.
    query = "SELECT attempt_id, quote_json, liabilities_json FROM run_budget_reservations WHERE "
    query += "account_key=?" if account_key is not None else "run_id=?"
    charged = pending = unresolved = 0
    for row in conn.execute(query, (account_key if account_key is not None else run_id,)):
        for item in _states(conn, row).values():
            if item.settlement_sha256 is None:
                pending += item.maximum_units
                unresolved += 1
            else:
                charged += item.charged_units
    return {"charged_units": charged, "pending_units": pending,
            "exposure_units": charged + pending, "unresolved_components": unresolved}


def create_account(conn, value: RunBudgetAccountV1):
    _writer(conn)
    encoded, digest = _encoded(value)
    old = conn.execute("SELECT * FROM run_budget_accounts WHERE account_key=?", (value.account_key,)).fetchone()
    if old is not None:
        if old["request_json"] != encoded or old["request_sha256"] != digest:
            raise BudgetRefused("budget account identity was reused with different bound bytes")
        _account(conn, value.account_key)
        return {"account_key": value.account_key, "request_sha256": digest}
    conn.execute("INSERT INTO run_budget_accounts VALUES(?,?,?,?,?,?)", (
        value.account_key, value.currency, value.decimal_places, value.limit_units, encoded, digest))
    return {"account_key": value.account_key, "request_sha256": digest}


def _quote_total(value, now):
    quote = value.quote
    if not quote.observed_at_unix <= now < quote.valid_until_unix:
        raise BudgetRefused("budget quote is stale or its observation is in the future")
    parts = quote.liabilities.model_dump()
    if any(amount is None for amount in parts.values()):
        raise BudgetRefused("budget quote contains unavailable cost; unknown is not zero")
    return sum(parts.values())


def bind_run(conn, run_id: str, value: RunBudgetBindingV1):
    _writer(conn)
    row, old = _binding(conn, run_id)
    encoded, digest = _encoded(value)
    if row is not None and row["request_sha256"] == digest and row["request_json"] == encoded:
        return {"run_id": run_id, "request_sha256": digest}
    if value.expected_previous_sha256 != (row["request_sha256"] if row is not None else None):
        raise BudgetRefused("budget binding predecessor changed")
    run = conn.execute("SELECT executor_identity,state FROM runs WHERE run_id=?", (run_id,)).fetchone()
    if run is None:
        raise BudgetRefused("native durable run is unavailable")
    if run["state"] not in {"declared", "admitted", "stopped", "failed"}:
        raise BudgetRefused("budget binding can change only at an inactive native run boundary")
    if conn.execute(
        "SELECT 1 FROM run_attempts a LEFT JOIN run_budget_reservations b USING(attempt_id) "
        "WHERE a.run_id=? AND b.attempt_id IS NULL LIMIT 1", (run_id,)
    ).fetchone():
        raise BudgetRefused("prior unpriced native attempts cannot silently become zero-cost budget history")
    _, account = _account(conn, value.account_key)
    dimensions = (value.quote.currency, value.quote.decimal_places)
    if dimensions != (account.currency, account.decimal_places):
        raise BudgetRefused("budget quote currency/scale differs from its account")
    if old is not None and dimensions != (old.quote.currency, old.quote.decimal_places):
        raise BudgetRefused("a native run cannot mix monetary currencies or scales")
    if value.quote.executor_identity != run["executor_identity"]:
        raise BudgetRefused("budget quote belongs to a different native executor")
    total = _quote_total(value, int(time.time()))
    if total > value.job_limit_units or total > account.limit_units:
        raise BudgetRefused("quoted attempt exceeds a declared budget limit")
    if _exposure(conn, run_id=run_id)["exposure_units"] > value.job_limit_units:
        raise BudgetRefused("job budget is below retained exposure")
    conn.execute("INSERT INTO run_budget_bindings VALUES(?,?,?,?) ON CONFLICT(run_id) DO UPDATE SET "
                 "account_key=excluded.account_key,request_json=excluded.request_json,request_sha256=excluded.request_sha256",
                 (run_id, value.account_key, encoded, digest))
    return {"run_id": run_id, "request_sha256": digest}


def reserve_attempt(conn, run_id: str, attempt_id: str, requires_budget: bool = False):
    _writer(conn)
    row, value = _binding(conn, run_id)
    if row is None:
        if requires_budget:
            raise BudgetRefused("selected metered executor requires a native budget binding before launch")
        return None  # Existing unbound host-local runs remain supported.
    if conn.execute("SELECT 1 FROM run_budget_reservations WHERE attempt_id=?", (attempt_id,)).fetchone():
        raise BudgetRefused("fresh native attempt already has a budget reservation")
    attempt = conn.execute("SELECT run_id FROM run_attempts WHERE attempt_id=?", (attempt_id,)).fetchone()
    if attempt is None or attempt[0] != run_id:
        raise BudgetRefused("budget reservation requires the same native run/attempt identity")
    _, account = _account(conn, value.account_key)
    if (value.quote.currency, value.quote.decimal_places) != (account.currency, account.decimal_places):
        raise BudgetRefused("budget quote currency/scale differs from its account")
    total = _quote_total(value, int(time.time()))
    if _exposure(conn, account_key=value.account_key)["exposure_units"] + total > account.limit_units:
        raise BudgetRefused("aggregate budget exposure would exceed its limit")
    if _exposure(conn, run_id=run_id)["exposure_units"] + total > value.job_limit_units:
        raise BudgetRefused("job budget exposure would exceed its limit")
    parts = {key: {"maximum_units": str(amount), "charged_units": None, "settlement_sha256": None}
             for key, amount in value.quote.liabilities.model_dump().items()}
    conn.execute("INSERT INTO run_budget_reservations VALUES(?,?,?,?,?,?)", (
        attempt_id, run_id, value.account_key, row["request_sha256"],
        canonical_bytes(value.quote.model_dump(mode="json")).decode(), canonical_bytes(parts).decode()))
    return {"attempt_id": attempt_id, "account_key": value.account_key,
            "binding_sha256": row["request_sha256"], "reserved_units": str(total)}


def settle_component(conn, attempt_id: str, value: RunBudgetSettlementV1):
    _writer(conn)
    row = conn.execute("SELECT * FROM run_budget_reservations WHERE attempt_id=?", (attempt_id,)).fetchone()
    if row is None:
        raise BudgetRefused("native budget reservation is unavailable")
    attempt = conn.execute("SELECT state FROM run_attempts WHERE attempt_id=?", (attempt_id,)).fetchone()
    if attempt is None or attempt[0] in {"running", "waiting", "stopping"}:
        raise BudgetRefused("billing settlement requires a terminal native attempt; a stop request is insufficient")
    if value.observed_at_unix > int(time.time()):
        raise BudgetRefused("billing settlement observation is in the future")
    parts = _states(conn, row)
    part = parts[value.component]
    if part.settlement_sha256 != value.expected_previous_sha256:
        raise BudgetRefused("billing settlement predecessor changed")
    _, digest = _encoded(value)
    parts[value.component] = part.model_copy(update={"charged_units": value.charged_units, "settlement_sha256": digest})
    conn.execute("UPDATE run_budget_reservations SET liabilities_json=? WHERE attempt_id=?", (
        canonical_bytes({key: item.model_dump(mode="json") for key, item in parts.items()}).decode(), attempt_id))
    return {"attempt_id": attempt_id, "component": value.component, "settlement_sha256": digest,
            "charged_units": str(value.charged_units), "exceeded_quote": value.charged_units > part.maximum_units}


def account_status(conn, account_key: str):
    row, value = _account(conn, account_key)
    totals = _exposure(conn, account_key=account_key)
    return {**value.model_dump(mode="json"), **_wire_totals(totals), "request_sha256": row["request_sha256"],
            "remaining_units": str(value.limit_units - totals["exposure_units"]),
            "over_limit": totals["exposure_units"] > value.limit_units}


def run_status(conn, run_id: str):
    row, value = _binding(conn, run_id)
    if row is None:
        return {"run_id": run_id, "binding": None, "proof_limit": "unbound host-local run; no paid-route qualification"}
    totals = _exposure(conn, run_id=run_id)
    attempts = [dict(r) for r in conn.execute(
        "SELECT b.attempt_id,a.state AS process_state,b.account_key,b.binding_sha256,b.quote_json,b.liabilities_json "
        "FROM run_budget_reservations b JOIN run_attempts a USING(attempt_id) WHERE b.run_id=? ORDER BY a.attempt_number", (run_id,))]
    for attempt in attempts:
        attempt["liabilities"] = {key: item.model_dump(mode="json") for key, item in _states(conn, attempt).items()}
        del attempt["quote_json"], attempt["liabilities_json"]
    return {"run_id": run_id, "binding": value.model_dump(mode="json"), "request_sha256": row["request_sha256"],
            **_wire_totals(totals), "remaining_units": str(value.job_limit_units - totals["exposure_units"]), "attempts": attempts,
            "quote_freshness": "future" if int(time.time()) < value.quote.observed_at_unix else (
                "stale" if int(time.time()) >= value.quote.valid_until_unix else "current"),
            "proof_limit": "native admission accounting; external bounded billing lifecycle is separately qualified"}
