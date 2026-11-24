"""Native admission, exact money, retained liabilities and recovery checks.

Amounts/quotes are planted test facts, never provider prices or spending grants.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from lattice import LatticeStore
from lattice import run_budget
from lattice.canonical import canonical_bytes, sha256_bytes
from lattice.contracts import (
    RunBudgetAccountV1, RunBudgetBindingV1, RunBudgetQuoteV1,
    RunBudgetLiabilitiesV1, RunBudgetSettlementV1, RunAttemptFinishV1,
)
from lattice.store import LatticeConflict
from test_durable_runs import _declaration, _start

NOW = 2_000_000_000
QUOTE_RAW = b"Planted synthetic quote source; not a provider price."
INVOICE_RAW = b"Planted synthetic invoice source; not a provider bill."
QUOTE_SHA = sha256_bytes(QUOTE_RAW)
INVOICE_SHA = sha256_bytes(INVOICE_RAW)


@pytest.fixture(autouse=True)
def budget_clock(monkeypatch):
    monkeypatch.setattr(run_budget, "time", SimpleNamespace(time=lambda: NOW))


def account(key="shared", limit=100):
    return RunBudgetAccountV1(account_key=key, currency="USD", decimal_places=6,
                              limit_units=limit, authority_ref="fixture:explicit-limit")


def binding(*, job_limit=100, compute=40, storage=20, previous=None, executor="lattice-local-process-v1", **kw):
    quote = RunBudgetQuoteV1(
        executor_identity=executor, currency="USD", decimal_places=6,
        observed_at_unix=NOW-10, valid_until_unix=NOW+10,
        source_ref="lattice:blob/"+QUOTE_SHA, source_sha256=QUOTE_SHA,
        liabilities=RunBudgetLiabilitiesV1(compute=compute, storage=storage, controller=5, egress=5, other=0),
    ).model_dump(mode="json")
    quote.update(kw)
    return RunBudgetBindingV1(account_key="shared", job_limit_units=job_limit,
                              quote=quote, expected_previous_sha256=previous, authority_ref="fixture:binding-grant")


def run(env, key="one", bound=True):
    store=env["store"]
    store.blobs.put(QUOTE_RAW);store.blobs.put(INVOICE_RAW)
    declaration = _declaration(env, operation_key="budget-"+key)
    record=store.declare_run(declaration)
    run_id=record["run_id"]
    store.admit_run(run_id)
    if bound:
        store.create_run_budget_account(account())
        store.bind_run_budget(run_id,binding())
    return run_id


def stop(store, attempt):
    store.finish_run_attempt(attempt["attempt_id"], RunAttemptFinishV1(state="stopped"))


def settlement(component="compute", charged=30, previous=None, key="bill-invoice-one"):
    return RunBudgetSettlementV1(idempotency_key=key, component=component, charged_units=charged,
        expected_previous_sha256=previous, observed_at_unix=NOW,
        source_ref="lattice:blob/"+INVOICE_SHA, source_sha256=INVOICE_SHA)


@pytest.mark.oracle
def test_native_start_reserves_once_and_stop_keeps_every_liability(lattice_env):
    s=lattice_env["store"];rid=run(lattice_env)
    a=s.start_run_attempt(rid,_start("budget-start-one"))
    assert s.get_run_budget_account("shared")["exposure_units"]=="70"
    assert s.start_run_attempt(rid,_start("budget-start-one"))["attempt_id"]==a["attempt_id"]
    stop(s,a)
    report=s.get_run_budget(rid)
    assert report["exposure_units"]=="70" and report["unresolved_components"]==5
    assert report["attempts"][0]["process_state"]=="stopped"
    with pytest.raises(LatticeConflict,match="aggregate"):
        s.resume_run(rid,_start("budget-resume-one"))
    assert len(s.get_run(rid)["attempts"])==1
    assert s.get_run(rid)["state"]=="stopped"
    assert s.get_run_budget_account("shared")["exposure_units"]=="70"


@pytest.mark.oracle
def test_partial_final_billing_correction_and_retry_keep_exact_totals(lattice_env):
    s=lattice_env["store"];rid=run(lattice_env)
    a=s.start_run_attempt(rid,_start("budget-invoice-one"));stop(s,a)
    first=settlement();receipt=s.settle_run_budget(a["attempt_id"],first)
    assert s.settle_run_budget(a["attempt_id"],first)==receipt
    assert s.get_run_budget(rid)["exposure_units"]=="60"  # 30 actual + 30 still held
    with pytest.raises(LatticeConflict,match="idempotency"):
        s.settle_run_budget(a["attempt_id"],first.model_copy(update={"charged_units":31}))
    correction=settlement(charged=25, previous=receipt["settlement_sha256"],key="bill-correction-two")
    s.settle_run_budget(a["attempt_id"],correction)
    assert s.settle_run_budget(a["attempt_id"],first)==receipt  # original response survives later facts
    assert s.get_run_budget(rid)["exposure_units"]=="55"
    for component in ("storage","controller","egress","other"):
        s.settle_run_budget(a["attempt_id"],settlement(component,0,key="bill-final-"+component))
    assert s.get_run_budget_account("shared")["exposure_units"]=="25"
    s.resume_run(rid,_start("budget-invoice-resume"))
    assert s.get_run_budget_account("shared")["exposure_units"]=="95"
    assert LatticeStore(lattice_env["config"]).get_run_budget(rid)["exposure_units"]=="95"


@pytest.mark.oracle
def test_actual_overrun_is_retained_and_blocks_new_admission(lattice_env):
    s=lattice_env["store"];rid=run(lattice_env)
    a=s.start_run_attempt(rid,_start("budget-overrun-one"));stop(s,a)
    result=s.settle_run_budget(a["attempt_id"],settlement(charged=130))
    assert result["exceeded_quote"] is True
    report=s.get_run_budget_account("shared")
    assert report["over_limit"] and report["exposure_units"]=="160" and report["remaining_units"]=="-60"
    with pytest.raises(LatticeConflict,match="aggregate"):
        s.resume_run(rid,_start("budget-overrun-resume"))


@pytest.mark.oracle
def test_concurrent_native_stores_cannot_spend_the_same_remaining_capacity(lattice_env):
    one=run(lattice_env,"one");two=run(lattice_env,"two")
    stores=(lattice_env["store"],LatticeStore(lattice_env["config"]))
    barrier=Barrier(2)
    def start(args):
        store,rid,key=args;barrier.wait(timeout=10)
        try: return store.start_run_attempt(rid,_start(key))["attempt_id"]
        except LatticeConflict as err:return str(err)
    with ThreadPoolExecutor(max_workers=2) as pool:
        results=list(pool.map(start,[(stores[0],one,"budget-race-one"),(stores[1],two,"budget-race-two")]))
    assert sum(x.startswith("runattempt_") for x in results)==1
    assert sum("aggregate" in x for x in results)==1
    assert stores[0].get_run_budget_account("shared")["exposure_units"]=="70"


@pytest.mark.contract
@pytest.mark.parametrize("value",[True,1.5,"040","4e1","40.0","+40"," 40",-1,2**63])
def test_money_refuses_coercion_and_unrepresentable_sqlite_integers(value):
    with pytest.raises(ValidationError):account(limit=value)
    with pytest.raises(ValidationError):binding(compute=value)


@pytest.mark.contract
@pytest.mark.parametrize("change,reason",[
    ({"compute":None},"unknown"), ({"valid_until_unix":NOW},"stale"),
    ({"observed_at_unix":NOW+1},"future"),({"currency":"EUR"},"currency"),
    ({"decimal_places":2},"scale"),({"executor":"other-executor"},"executor"),
])
def test_unavailable_stale_or_mismatched_quotes_never_bind(lattice_env,change,reason):
    s=lattice_env["store"];rid=run(lattice_env,bound=False);s.create_run_budget_account(account())
    with pytest.raises(LatticeConflict,match=reason):s.bind_run_budget(rid,binding(**change))
    assert s.get_run_budget(rid)["binding"] is None
    assert s.get_run_budget_account("shared")["exposure_units"]=="0"


@pytest.mark.contract
def test_quote_renewal_keeps_prior_reservation_and_stale_predecessors_fail(lattice_env,monkeypatch):
    s=lattice_env["store"];rid=run(lattice_env)
    initial=s.get_run_budget(rid)["request_sha256"]
    monkeypatch.setattr(run_budget,"time",SimpleNamespace(time=lambda:NOW+20))
    with pytest.raises(LatticeConflict,match="stale"):s.start_run_attempt(rid,_start("budget-stale-start"))
    assert s.get_run(rid)["attempts"]==[]
    renewed=binding(previous=initial,observed_at_unix=NOW+19,valid_until_unix=NOW+30)
    result=s.bind_run_budget(rid,renewed)
    attempt=s.start_run_attempt(rid,_start("budget-stale-start"))
    report=s.get_run_budget(rid)
    assert report["attempts"][0]["binding_sha256"]==result["request_sha256"]
    assert report["exposure_units"]=="70"
    stop(s, attempt)
    monkeypatch.setattr(run_budget, "time", SimpleNamespace(time=lambda: NOW+40))
    cheaper = binding(compute=10, previous=result["request_sha256"],
                      observed_at_unix=NOW+39, valid_until_unix=NOW+50)
    s.bind_run_budget(rid, cheaper)
    report = s.get_run_budget(rid)
    assert report["exposure_units"] == "70"
    assert report["attempts"][0]["liabilities"]["compute"]["maximum_units"] == "40"


@pytest.mark.contract
def test_settlement_requires_terminal_attempt_and_keeps_native_idempotency(lattice_env):
    s=lattice_env["store"];rid=run(lattice_env)
    a=s.start_run_attempt(rid,_start("budget-active-one"))
    with pytest.raises(LatticeConflict,match="terminal"):s.settle_run_budget(a["attempt_id"],settlement())
    assert s.get_run_budget(rid)["exposure_units"]=="70"
    stop(s,a);receipt=s.settle_run_budget(a["attempt_id"],settlement())
    with pytest.raises(LatticeConflict,match="predecessor"):
        s.settle_run_budget(a["attempt_id"],settlement(key="bill-wrong-predecessor"))
    assert s.get_run_budget(rid)["exposure_units"]=="60"
    assert receipt["settlement_sha256"]


@pytest.mark.contract
def test_account_and_binding_identity_and_plain_host_local_compatibility(lattice_env):
    s=lattice_env["store"];rid=run(lattice_env)
    with pytest.raises(LatticeConflict,match="different bound bytes"):
        s.create_run_budget_account(account(limit=101))
    with pytest.raises(LatticeConflict,match="predecessor"):
        s.bind_run_budget(rid,binding(compute=41))
    plain=run(lattice_env,"plain",bound=False)
    s.start_run_attempt(plain,_start("budget-plain-start"))
    assert s.get_run_budget(plain)["binding"] is None
    assert s.get_run_budget_account("shared")["exposure_units"]=="0"


@pytest.mark.contract
def test_budget_mutation_cannot_open_a_second_writer_or_outlive_the_native_transaction(lattice_env):
    s=lattice_env["store"]
    with s._connect() as conn:
        with pytest.raises(run_budget.BudgetRefused,match="caller-owned"):
            run_budget.create_account(conn,account())
    with pytest.raises(RuntimeError,match="planted interruption"):
        with s.transaction() as conn:
            run_budget.create_account(conn,account())
            raise RuntimeError("planted interruption")
    with pytest.raises(LatticeConflict,match="unavailable"):s.get_run_budget_account("shared")


@pytest.mark.contract
def test_run_declaration_bytes_survive_optional_budget_binding(lattice_env):
    s=lattice_env["store"];rid=run(lattice_env,bound=False)
    before=s.get_run(rid)["declaration"]
    s.create_run_budget_account(account());s.bind_run_budget(rid,binding())
    assert canonical_bytes(s.get_run(rid)["declaration"])==canonical_bytes(before)


@pytest.mark.contract
@pytest.mark.parametrize("flag",[True,"true",1,None])
def test_selected_metered_executor_cannot_omit_native_budget(lattice_env,flag):
    s=lattice_env["store"];rid=run(lattice_env,bound=False)
    request=_start("budget-required-start")
    request.executor_binding["requires_monetary_budget"]=flag
    with pytest.raises(LatticeConflict,match="binding|boolean"):
        s.start_run_attempt(rid,request)
    assert s.get_run(rid)["attempts"]==[] and s.get_run(rid)["state"]=="admitted"


@pytest.mark.contract
def test_stored_budget_request_corruption_is_failure_not_empty_allowance(lattice_env):
    s=lattice_env["store"];run(lattice_env)
    with s.transaction() as conn:
        conn.execute("UPDATE run_budget_accounts SET request_json=? WHERE account_key='shared'", ('{}',))
    with pytest.raises(LatticeConflict,match="identity changed"):
        s.get_run_budget_account("shared")


@pytest.mark.oracle
@pytest.mark.parametrize("operation", ["account", "run", "start"])
def test_reservation_quote_disagreement_cannot_understate_exposure(lattice_env, operation):
    store = lattice_env["store"]
    incumbent = run(lattice_env, "incumbent")
    candidate = run(lattice_env, "candidate")
    attempt = store.start_run_attempt(incumbent, _start("budget-incumbent"))
    assert store.get_run_budget_account("shared")["exposure_units"] == "70"

    # Both JSON documents still validate. Only the liability projection lost
    # the 40-unit compute hold, enough to allow another 70-unit reservation.
    with store.transaction() as conn:
        changed = conn.execute(
            "UPDATE run_budget_reservations "
            "SET liabilities_json=json_set(liabilities_json, '$.compute.maximum_units', '0') "
            "WHERE attempt_id=?",
            (attempt["attempt_id"],),
        )
        assert changed.rowcount == 1

    with pytest.raises(LatticeConflict, match="liability maxima disagree with the reserved quote"):
        if operation == "account":
            store.get_run_budget_account("shared")
        elif operation == "run":
            store.get_run_budget(incumbent)
        else:
            store.start_run_attempt(candidate, _start("budget-candidate"))
    assert store.get_run(candidate)["attempts"] == []
    assert store.get_run(candidate)["state"] == "admitted"


@pytest.mark.oracle
@pytest.mark.parametrize("billing_history", ["no_receipt", "corrected_receipt"])
@pytest.mark.parametrize("operation", ["account", "start"])
def test_budget_cannot_release_a_hold_from_an_unconfirmed_charge(lattice_env, billing_history, operation):
    store = lattice_env["store"]
    incumbent = run(lattice_env, "billed")
    candidate = run(lattice_env, "next")
    attempt = store.start_run_attempt(incumbent, _start("budget-billed"))
    stop(store, attempt)
    attempt_id = attempt["attempt_id"]

    erroneous_receipt = "1" * 64
    if billing_history == "corrected_receipt":
        original = store.settle_run_budget(attempt_id, settlement(charged=0))
        erroneous_receipt = original["settlement_sha256"]
        correction = settlement(charged=40, previous=erroneous_receipt, key="actual-correction")
        store.settle_run_budget(attempt_id, correction)
    assert store.get_run_budget_account("shared")["exposure_units"] == "70"

    with store.transaction() as conn:
        changed = conn.execute(
            "UPDATE run_budget_reservations SET liabilities_json=json_set(liabilities_json, "
            "'$.compute.charged_units', '0', '$.compute.settlement_sha256', ?) WHERE attempt_id=?",
            (erroneous_receipt, attempt_id),
        )
        assert changed.rowcount == 1

    with pytest.raises(LatticeConflict, match="liability charges disagree with accepted settlement history"):
        if operation == "account":
            store.get_run_budget_account("shared")
        else:
            store.start_run_attempt(candidate, _start("budget-next"))
    assert store.get_run(candidate)["attempts"] == []
    assert store.get_run(candidate)["state"] == "admitted"


@pytest.mark.contract
def test_operator_api_budget_paths_keep_auth_and_native_records(lattice_env):
    from fastapi.testclient import TestClient
    from lattice.server import create_app
    from lattice.security import ensure_cli_token
    s=lattice_env["store"];rid=run(lattice_env,bound=False)
    with TestClient(create_app(lattice_env["config"])) as client:
        path="/api/v1/run-budget-accounts"
        payload=account().model_dump(mode="json")
        assert client.post(path,json=payload).status_code==403
        assert client.get(path+"/shared").status_code==403
        headers={"authorization":"Bearer "+ensure_cli_token(lattice_env["config"].operator_token)}
        assert client.post(path,json=payload,headers=headers).status_code==201
        result=client.post("/api/v1/runs/"+rid+"/budget",json=binding().model_dump(mode="json"),headers=headers)
        assert result.status_code==200,result.text
        report=client.get("/api/v1/runs/"+rid+"/budget",headers=headers)
        assert report.status_code==200 and report.json()["remaining_units"]=="100"
        assert client.get(path+"/missing",headers=headers).status_code==409
        assert client.post(path,json={**payload,"limit_units":1.5},headers=headers).status_code==422


@pytest.mark.contract
def test_native_client_budget_methods_use_exact_endpoints(monkeypatch):
    from lattice.client import LatticeClient
    calls=[]
    def request(_self,method,path,payload=None,**kw):
        calls.append((method,path,payload));return {"fixture":True}
    monkeypatch.setattr(LatticeClient,"_request",request)
    client=LatticeClient("http://127.0.0.1:9010","fixture-token","127.0.0.1:9010")
    client.create_run_budget_account(account());client.run_budget_account("shared")
    client.bind_run_budget("run-a",binding());client.run_budget("run-a")
    client.settle_run_budget("attempt-a",settlement())
    assert [(m,p) for m,p,_ in calls]==[
        ("POST","/api/v1/run-budget-accounts"),("GET","/api/v1/run-budget-accounts/shared"),
        ("POST","/api/v1/runs/run-a/budget"),("GET","/api/v1/runs/run-a/budget"),
        ("POST","/api/v1/run-budget-reservations/attempt-a/settlements")]
    assert calls[0][2]==account().model_dump(mode="json")
    assert calls[2][2]==binding().model_dump(mode="json")
    assert calls[4][2]==settlement().model_dump(mode="json")


@pytest.mark.asyncio
@pytest.mark.oracle
async def test_actual_supervisor_refuses_stale_budget_before_worker_launch(lattice_env,tmp_path):
    from test_run_supervisor import _bound_fixture
    from lattice.run_supervisor import DurableRunSupervisor
    declaration,work_root,release=_bound_fixture(lattice_env,tmp_path,operation_key="stale-budget-worker",behavior="normal")
    s=lattice_env["store"];rid=s.declare_run(declaration)["run_id"];s.admit_run(rid)
    s.blobs.put(QUOTE_RAW)
    s.create_run_budget_account(account())
    s.bind_run_budget(rid,binding(executor=declaration.executor_identity))
    # The declaration and its worker remain valid; only monetary freshness fails.
    run_budget.time=SimpleNamespace(time=lambda:NOW+20)
    supervisor=DurableRunSupervisor(s,journal_root=tmp_path/"journals")
    await supervisor.start()
    try:
        with pytest.raises(LatticeConflict,match="stale"):
            await supervisor.execute(rid,"budget-supervisor-stale")
        assert not (work_root/"reached-two").exists()
        assert not (work_root/"result-one.txt").exists()
        assert s.get_run(rid)["attempts"]==[]
    finally:
        await supervisor.shutdown_for_restart()


@pytest.mark.oracle
def test_budget_holds_survive_native_snapshot_and_independent_restore(lattice_env,tmp_path):
    from lattice import snapshot
    from ops.verify_snapshot_v5 import verify_snapshot_v5
    s=lattice_env["store"];rid=run(lattice_env)
    a=s.start_run_attempt(rid,_start("budget-backup-start"));stop(s,a)
    s.settle_run_budget(a["attempt_id"],settlement())
    saved=snapshot.create_online_snapshot(lattice_env["config"].data_root,reason="budget-recovery-fixture")
    report=verify_snapshot_v5(saved)
    assert report["schema_version"]==18 and report["capture_verified"]
    destination=tmp_path/"restored"
    snapshot.restore_snapshot(saved,destination)
    from dataclasses import replace
    restored=LatticeStore(replace(lattice_env["config"],data_root=destination))
    assert restored.get_run_budget(rid)["exposure_units"]=="60"
    assert restored.get_run_budget_account("shared")["pending_units"]=="30"
    assert restored.blobs.get(QUOTE_SHA)==QUOTE_RAW
    assert restored.blobs.get(INVOICE_SHA)==INVOICE_RAW
    with restored._connect() as conn:
        assert conn.execute("SELECT COUNT(*) FROM events WHERE event_type='durable-run-budget.settled'").fetchone()[0]==1


@pytest.mark.contract
def test_attaching_a_budget_cannot_erase_prior_unpriced_attempts(lattice_env):
    s=lattice_env["store"];rid=run(lattice_env,bound=False)
    attempt=s.start_run_attempt(rid,_start("unpriced-prior-attempt"));stop(s,attempt)
    s.create_run_budget_account(account())
    with pytest.raises(LatticeConflict,match="prior unpriced"):
        s.bind_run_budget(rid,binding())
    assert s.get_run_budget(rid)["binding"] is None
    assert len(s.get_run(rid)["attempts"])==1


@pytest.mark.oracle
def test_independent_reader_rejects_missing_budget_table_after_outer_rebinding(lattice_env,tmp_path):
    from contextlib import closing
    import shutil
    import sqlite3
    from lattice import snapshot
    from ops.verify_snapshot_v5 import verify_snapshot_v5, SnapshotValidationError
    from test_snapshot_independent import rebind
    s=lattice_env["store"];rid=run(lattice_env)
    attempt=s.start_run_attempt(rid,_start("budget-missing-table"));stop(s,attempt)
    saved=snapshot.create_online_snapshot(lattice_env["config"].data_root,reason="budget-table-negative")
    assert verify_snapshot_v5(saved)["schema_version"]==18
    damaged=tmp_path/"damaged-copy";shutil.copytree(saved,damaged)
    with closing(sqlite3.connect(damaged/"lattice.sqlite3")) as conn:
        conn.execute("DROP TABLE run_budget_reservations")
        conn.commit()
    rebind(damaged)  # Repair outer byte hashes; missing domain state must still fail.
    with pytest.raises(SnapshotValidationError,match="schema table coverage"):
        verify_snapshot_v5(damaged)
    assert verify_snapshot_v5(saved)["capture_verified"]


@pytest.mark.oracle
def test_large_money_is_exact_across_native_canonical_events_and_status(lattice_env):
    s=lattice_env["store"];rid=run(lattice_env,bound=False)
    limit=2**63-1;compute=2**53+17
    s.create_run_budget_account(account(limit=limit))
    s.bind_run_budget(rid,binding(job_limit=limit,compute=compute))
    attempt=s.start_run_attempt(rid,_start("budget-large-amount"));stop(s,attempt)
    report=s.get_run_budget_account("shared")
    assert report["limit_units"]==str(limit)
    assert report["exposure_units"]==str(compute+30)
    s.settle_run_budget(attempt["attempt_id"],settlement(charged=limit))
    assert s.get_run_budget_account("shared")["exposure_units"]==str(limit+30)
    canonical_bytes(s.get_run_budget(rid))  # Every public amount remains JCS-safe.


@pytest.mark.oracle
def test_pre_budget_v1_and_v2_declarations_keep_frozen_serialization():
    import json
    from pathlib import Path
    from lattice.contracts import DurableRunDeclarationV1,DurableRunDeclarationV2
    fixture=json.loads((Path(__file__).parent/"fixtures/run-budget-legacy-declarations.json").read_text())
    assert fixture["generated_object"]["role"]=="canonical"
    assert fixture["generated_object"]["commitment"]["fields"]==["declarations"]
    for frozen in fixture["declarations"]:
        model=DurableRunDeclarationV1 if frozen["contract_version"]=="DurableRunDeclaration/1.0" else DurableRunDeclarationV2
        assert canonical_bytes(model.model_validate(frozen).model_dump(mode="json"))==canonical_bytes(frozen)


@pytest.mark.oracle
def test_distinct_large_money_histories_never_collapse_to_the_same_json():
    one=account(limit=str(2**53))
    two=account(limit=str(2**53+1))
    first=one.model_dump(mode="json");second=two.model_dump(mode="json")
    assert first["limit_units"]=="9007199254740992"
    assert second["limit_units"]=="9007199254740993"
    assert canonical_bytes(first)!=canonical_bytes(second)
    assert RunBudgetAccountV1.model_validate(second).limit_units==2**53+1


@pytest.mark.contract
def test_missing_price_evidence_refuses_binding_and_fresh_native_admission(lattice_env):
    s=lattice_env["store"];rid=run(lattice_env,bound=False)
    s.create_run_budget_account(account())
    s.blobs.path_for(QUOTE_SHA).unlink()
    with pytest.raises(LatticeConflict,match="evidence"):
        s.bind_run_budget(rid,binding())
    assert s.get_run_budget(rid)["binding"] is None
    s.blobs.put(QUOTE_RAW);accepted=s.bind_run_budget(rid,binding())
    s.blobs.path_for(QUOTE_SHA).unlink()
    assert s.bind_run_budget(rid,binding())==accepted  # Receipt loss does not erase the accepted binding.
    with pytest.raises(LatticeConflict,match="evidence"):
        s.start_run_attempt(rid,_start("budget-missing-source"))
    assert s.get_run(rid)["attempts"]==[]
    report=s.get_run_budget(rid)
    assert report["quote_evidence"]["state"]=="unavailable"
    assert report["exposure_units"]=="0"  # No attempt was admitted.


@pytest.mark.oracle
@pytest.mark.parametrize("missing",[QUOTE_SHA,INVOICE_SHA])
def test_independent_restore_membership_requires_exact_quote_and_invoice_bytes(lattice_env,tmp_path,missing):
    import shutil
    from lattice import snapshot
    from ops.verify_snapshot_v5 import verify_snapshot_v5,SnapshotValidationError
    from test_snapshot_independent import rebind, read_rows
    s=lattice_env["store"];rid=run(lattice_env)
    attempt=s.start_run_attempt(rid,_start("budget-source-recovery"));stop(s,attempt)
    s.settle_run_budget(attempt["attempt_id"],settlement())
    saved=snapshot.create_online_snapshot(lattice_env["config"].data_root,reason="budget-evidence-negative")
    assert verify_snapshot_v5(saved)["capture_verified"]
    damaged=tmp_path/"missing-cost-source";shutil.copytree(saved,damaged)
    (damaged/"blobs"/missing[:2]/missing).unlink()
    relative="blobs/"+missing[:2]+"/"+missing
    retained=read_rows(damaged,"retained.jsonl")
    assert any(row["path"]==relative for row in retained)
    rebind(damaged,streams={"retained.jsonl":[row for row in retained if row["path"]!=relative]})
    with pytest.raises(SnapshotValidationError) as failure:
        verify_snapshot_v5(damaged)
    assert missing in str(failure.value)
    assert verify_snapshot_v5(saved)["capture_verified"]


@pytest.mark.contract
def test_native_budget_source_helper_retains_exact_text_and_rejects_wrong_identity(monkeypatch):
    from lattice.client import LatticeClient,LatticeClientError
    client=LatticeClient("http://127.0.0.1:9010","fixture-token","127.0.0.1:9010")
    calls=[]
    def request(_self,method,path,payload):
        calls.append((method,path,payload))
        return {"block_id":"block-fixture","content_sha256":QUOTE_SHA}
    monkeypatch.setattr(LatticeClient,"_request",request)
    result=client.retain_run_budget_source("project-fixture",QUOTE_RAW.decode(),source_ref="fixture:original-price")
    assert result=={"block_id":"block-fixture","source_ref":"lattice:blob/"+QUOTE_SHA,"source_sha256":QUOTE_SHA}
    assert calls[0][:2]==("POST","/api/v1/context-blocks")
    assert calls[0][2]["content"].encode()==QUOTE_RAW and calls[0][2]["source_sha256"]==QUOTE_SHA
    monkeypatch.setattr(LatticeClient,"_request",lambda *a,**kw:{"block_id":"wrong","content_sha256":"0"*64})
    with pytest.raises(LatticeClientError,match="identity"):
        client.retain_run_budget_source("project-fixture",QUOTE_RAW.decode())


@pytest.mark.oracle
def test_job_limit_refuses_retry_even_when_shared_account_has_capacity(lattice_env):
    s=lattice_env["store"];rid=run(lattice_env,bound=False)
    s.create_run_budget_account(account(limit=1000));s.bind_run_budget(rid,binding(job_limit=100))
    attempt=s.start_run_attempt(rid,_start("budget-job-cap-one"));stop(s,attempt)
    with pytest.raises(LatticeConflict,match="job budget"):
        s.resume_run(rid,_start("budget-job-cap-two"))
    assert s.get_run_budget_account("shared")["remaining_units"]=="930"
    assert len(s.get_run(rid)["attempts"])==1


@pytest.mark.asyncio
@pytest.mark.oracle
async def test_real_budget_bound_worker_completes_without_releasing_unsettled_costs(lattice_env,tmp_path):
    from test_run_supervisor import _bound_fixture,_wait_until
    from lattice.run_supervisor import DurableRunSupervisor
    declaration,work_root,release=_bound_fixture(lattice_env,tmp_path,operation_key="budget-positive-worker",behavior="normal")
    release.touch()
    s=lattice_env["store"];s.blobs.put(QUOTE_RAW)
    rid=s.declare_run(declaration)["run_id"];s.admit_run(rid)
    s.create_run_budget_account(account());s.bind_run_budget(rid,binding(executor=declaration.executor_identity))
    supervisor=DurableRunSupervisor(s,journal_root=tmp_path/"journals")
    await supervisor.start()
    try:
        await supervisor.execute(rid,"budget-positive-attempt")
        await _wait_until(lambda:s.get_run(rid)["state"]=="completed")
        assert all(unit["state"]=="completed"for unit in s.get_run(rid)["units"])
        assert s.get_run_budget(rid)["exposure_units"]=="70"
        assert s.get_run_budget(rid)["attempts"][0]["process_state"]=="completed"
        assert (work_root/"result-one.txt").is_file()
    finally:
        await supervisor.shutdown_for_restart()


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_supervisor_loss_preserves_budget_hold_until_billing_is_observed(lattice_env, tmp_path, monkeypatch):
    import asyncio
    import json
    import os
    import sys
    import time

    from lattice.run_supervisor import DurableRunSupervisor
    from test_run_supervisor import CRASH_HOST, REPO_ROOT, _bound_fixture

    # The separately launched crash host uses its real clock. Both runtimes
    # must read the same quote window without granting any real spend.
    now = int(time.time())
    monkeypatch.setattr(run_budget, "time", SimpleNamespace(time=lambda: now))
    declaration, work_root, release = _bound_fixture(
        lattice_env, tmp_path, operation_key="budget-supervisor-loss", behavior="close-non-protocol-fds",
    )
    store = lattice_env["store"]
    store.blobs.put(QUOTE_RAW)
    store.blobs.put(INVOICE_RAW)
    run_id = store.declare_run(declaration)["run_id"]
    store.admit_run(run_id)
    store.create_run_budget_account(account())
    store.bind_run_budget(run_id, binding(
        executor=declaration.executor_identity, observed_at_unix=now - 1, valid_until_unix=now + 120,
    ))

    journals = tmp_path / "journals"
    ready = tmp_path / "crash-host-ready.json"
    first_key, retry_key = "budget-orphan-first", "budget-orphan-resume"
    recovery = DurableRunSupervisor(store, journal_root=journals)
    host = await asyncio.create_subprocess_exec(
        sys.executable, "-B", str(CRASH_HOST), "--data-root", str(lattice_env["config"].data_root),
        "--journal-root", str(journals), "--run-id", run_id, "--idempotency-key", first_key,
        "--worker-marker", str(work_root / "reached-two"), "--ready-file", str(ready),
        cwd=REPO_ROOT, env={"PATH": os.defpath, "PYTHONPATH": str(REPO_ROOT)},
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    try:
        try:
            _, stderr = await asyncio.wait_for(host.communicate(), timeout=30)
        finally:
            if host.returncode is None:
                host.kill()
                await host.wait()
            reconciled = await recovery.start()
        assert host.returncode == 91, stderr.decode(errors="replace")
        first_id = json.loads(ready.read_bytes())["attempt_id"]
        assert reconciled["orphaned_attempt_ids"] == [first_id]
        assert reconciled["processes_proven_dead"] == [first_id]

        replay = await recovery.execute(run_id, first_key)
        assert (replay["attempt_id"], replay["state"]) == (first_id, "orphaned")
        assert store.get_run_budget_account("shared")["exposure_units"] == "70"
        with pytest.raises(LatticeConflict, match="aggregate"):
            await recovery.execute(run_id, retry_key)
        assert len(store.get_run(run_id)["attempts"]) == 1

        compute_bill = settlement(charged=0, key="budget-orphan-compute-bill").model_copy(
            update={"observed_at_unix": now},
        )
        store.settle_run_budget(first_id, compute_bill)
        release.touch()
        replacement = await recovery.execute(run_id, retry_key)
        terminal = await asyncio.wait_for(recovery.wait(replacement["attempt_id"]), timeout=30)
        assert terminal["state"] == "completed"
        budget = store.get_run_budget(run_id)
        assert budget["exposure_units"] == "100"
        assert budget["attempts"][0]["liabilities"]["storage"]["settlement_sha256"] is None
        events = store.run_events_after(run_id, 0, 1000)
        starts = [event["subject_id"] for event in events if event["event_type"] == "durable-run-unit.started"]
        assert [starts.count(f"{run_id}:{unit}") for unit in ("one", "two", "three")] == [1, 2, 1]
    finally:
        await recovery.shutdown_for_restart()


@pytest.mark.contract
def test_budget_schema_supports_declared_pre29_validator_constructor():
    import subprocess,sys
    # Isolate the real contracts import behind 2.8's one-argument constructor
    # seam. This detects accidental use of 2.9-only kwargs, not all 2.8 behavior.
    code = """
import pydantic
original = pydantic.BeforeValidator
def before28(func):
    return original(func)
pydantic.BeforeValidator = before28
from lattice.contracts import RunBudgetAccountV1
schema = RunBudgetAccountV1.model_json_schema(mode='validation')['properties']['limit_units']
assert {part['type'] for part in schema['anyOf']} == {'integer','string'}
value = RunBudgetAccountV1(account_key='compat', currency='USD', decimal_places=6, limit_units='9007199254740993', authority_ref='fixture:compat')
assert value.model_dump(mode='json')['limit_units'] == '9007199254740993'
assert RunBudgetAccountV1.model_json_schema(mode='serialization')['properties']['limit_units']['type'] == 'string'
"""
    result=subprocess.run([sys.executable,'-B','-c',code],capture_output=True,text=True,timeout=20)
    assert result.returncode==0,result.stdout+result.stderr
