"""CLI for resolving, reserving, and retaining cumulative work."""

from __future__ import annotations

import json
from pathlib import Path

from .client import LatticeClient
from .cumulative_work_contracts import (
    WorkCheckpointV1,
    WorkClaimV1,
    WorkDisputeCoverageV1,
    WorkFinishV1,
    WorkProposalV1,
    WorkRefreshV1,
    WorkRenewV1,
    WorkReserveV1,
    WorkWaitV1,
)


MODELS = {
    "propose": WorkProposalV1,
    "refresh": WorkRefreshV1,
    "dispute-coverage": WorkDisputeCoverageV1,
    "reserve": WorkReserveV1,
    "claim": WorkClaimV1,
    "renew": WorkRenewV1,
    "checkpoint": WorkCheckpointV1,
    "wait": WorkWaitV1,
    "finish": WorkFinishV1,
}


def _read(path: str, model):
    return model.model_validate_json(Path(path).expanduser().read_text())


def _display(value, *, as_json: bool) -> None:
    if as_json:
        print(json.dumps(value, ensure_ascii=False, indent=2))
        return
    if isinstance(value, dict) and value.get("contract_version") == "CumulativeWorkMaterialEvidencePage/1.0":
        for item in value["items"]:
            print(f"{item['work_id']}  [{item['result_kind']}]  {item['title']}")
        print(f"Examined {value['examined']} completed results. Found {len(value['items'])} citations on this page.")
        if value["next_after"] is not None:
            print(f"More results to check. Continue with --after {value['next_after']}")
        return
    if isinstance(value, dict) and "items" in value:
        if value.get("contract_version") == "CumulativeWorkRegistryPreflight/1.0":
            print("Saved work candidates. Corpus coverage and reservation are unchecked.")
        for item in value["items"]:
            owner = f" · {item['owner_ref']}" if item.get("owner_ref") else ""
            print(f"{item['work_id']}  [{item['state']}]  {item['title']}{owner}")
        if not value["items"]:
            print("No cumulative work found.")
        if value.get("truncated"):
            print(f"Showing {value['returned']} of {value['matched']} matches.")
        return
    if isinstance(value, dict) and value.get("contract_version") == "CumulativeWorkStatus/1.0":
        print(f"Cumulative work: {value['total']} total")
        for state, count in value["counts"].items():
            print(f"{state}: {count}")
        if value["expired_lease_work_ids"]:
            print("Expired leases: " + ", ".join(value["expired_lease_work_ids"]))
        return
    if isinstance(value, dict) and value.get("contract_version") == "CumulativeWorkResultRead/1.0":
        work = value["path"][-1]
        print(f"{work['work_id']} · {work['state']} · revision {work['revision']}")
        if value["state"] == "retained-result":
            result = value["result"]
            print(f"{result['result_kind']}: {result['summary']}")
            print(result["content"])
            materials = {row["ref"]: row for row in value["material_evidence"]}
            for ref in result["evidence_refs"]:
                binding = materials.get(ref)
                if binding and binding["binding"] == "retained-coverage":
                    print(f"Evidence: {ref} · scope {binding['scope']} · SHA-256 {binding['sha256']}")
                else:
                    print(f"Evidence: {ref}")
        elif value["state"] == "retained-references":
            print("The saved review points to these candidates:")
            for row in value["candidates"]:
                print(row["candidate_ref"])
        else:
            print("No retained result for the current work revision.")
            if value["latest_checkpoint_block_id"]:
                print(f"Latest checkpoint: {value['latest_checkpoint_block_id']}")
        return
    if isinstance(value, dict) and "work_id" in value:
        print(f"{value['work_id']} — {value['title']}")
        print(f"State: {value['state']} · revision {value['revision']}")
        if value.get("reservation_outcome"):
            print(f"Reservation outcome: {value['reservation_outcome']}")
        coverage = value.get("coverage")
        if coverage:
            print(f"Coverage: {'complete' if coverage['complete'] else 'incomplete'} · {coverage['candidate_count']} candidates · {coverage['sha256']}")
        if value.get("lease"):
            print(f"Lease: {value['lease']['lease_id']} · {value['lease_status']} · {value['lease']['owner_ref']}")
        if value.get("latest_checkpoint_block_id"):
            print(f"Latest checkpoint: {value['latest_checkpoint_block_id']}")
        if value.get("result_block_id"):
            print(f"Result: {value['result_block_id']}")
        return
    print(json.dumps(value, ensure_ascii=False, indent=2))


def command(args) -> int:
    action = args.work_action
    if action == "result":
        from .cumulative_work_result import read_result
        result = read_result(LatticeClient.from_environment(provision_token=False), args.work_id)
        _display(result, as_json=args.json)
        return 0
    if action == "preflight":
        value = _read(args.request, WorkProposalV1)
        client = LatticeClient.from_environment(provision_token=False)
        _display(client.work_preflight(value, limit=args.limit), as_json=args.json)
        return 0
    if action == "evidence":
        client = LatticeClient.from_environment(provision_token=False)
        _display(client.work_material_evidence(args.version_id, after=args.after), as_json=args.json)
        return 0
    client = LatticeClient.from_environment()
    if action == "status":
        result = client.work_status()
    elif action == "list":
        result = client.work_list(state=args.state, scope_ref=args.scope, query=args.query, limit=args.limit)
    elif action == "show":
        result = client.work_get(args.work_id)
    elif action == "propose":
        result = client.work_propose(_read(args.request, WorkProposalV1))
    else:
        result = client.work_action(args.work_id, action, _read(args.request, MODELS[action]))
    _display(result, as_json=args.json)
    if isinstance(result, dict) and result.get("reservation_outcome") == "blocked":
        return 2
    return 0


def add_parser(subparsers) -> None:
    root = subparsers.add_parser("work", help="resolve and operate cumulative utility-deduplicated work")
    actions = root.add_subparsers(dest="work_action", required=True)

    status = actions.add_parser("status", help="show active, terminal, and expired-lease work")
    status.add_argument("--json", action="store_true")
    status.set_defaults(handler=command)

    listing = actions.add_parser("list", help="list a project fold or search the retained work registry")
    listing.add_argument("--state")
    listing.add_argument("--scope")
    listing.add_argument("--query")
    listing.add_argument("--limit", type=int, default=100)
    listing.add_argument("--json", action="store_true")
    listing.set_defaults(handler=command)

    show = actions.add_parser("show", help="inspect one work item, its coverage, and its timeline")
    show.add_argument("work_id")
    show.add_argument("--json", action="store_true")
    show.set_defaults(handler=command)

    result = actions.add_parser("result", help="open retained result bytes through the saved work resolution")
    result.add_argument("work_id")
    result.add_argument("--json", action="store_true")
    result.set_defaults(handler=command)

    evidence = actions.add_parser("evidence", help="find completed results citing an exact Octopus material version")
    evidence.add_argument("version_id")
    evidence.add_argument("--after", help="continue from the previous evidence page")
    evidence.add_argument("--json", action="store_true")
    evidence.set_defaults(handler=command)

    preflight = actions.add_parser("preflight", help="find prior work without collecting corpus coverage")
    preflight.add_argument("--request", required=True, help="CumulativeWorkProposal/1.0 JSON file")
    preflight.add_argument("--limit", type=int, default=100)
    preflight.add_argument("--json", action="store_true")
    preflight.set_defaults(handler=command)

    propose = actions.add_parser("propose", help="persist intent and resolve it against prior work and Octopus")
    propose.add_argument("--request", required=True, help="CumulativeWorkProposal/1.0 JSON file")
    propose.add_argument("--json", action="store_true")
    propose.set_defaults(handler=command)

    help_text = {
        "refresh": "refresh stale or incomplete candidate coverage",
        "dispute-coverage": "record a dispute against one exact search request or response",
        "reserve": "adjudicate every candidate and atomically reserve or reuse the work",
        "claim": "claim retained waiting work or an expired lease",
        "renew": "renew the active lease",
        "checkpoint": "persist incremental progress and resumption state",
        "wait": "release the lease while preserving resumable work",
        "finish": "publish a reusable result, negative result, failure, or abandonment",
    }
    for name, description in help_text.items():
        item = actions.add_parser(name, help=description)
        item.add_argument("work_id")
        item.add_argument("--request", required=True, help=f"{MODELS[name].__name__} JSON file")
        item.add_argument("--json", action="store_true")
        item.set_defaults(handler=command)
