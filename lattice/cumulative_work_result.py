"""Follow a saved utility resolution without searching or reserving again."""

from __future__ import annotations

import re

from .canonical import sha256_json, strict_json_loads


# Each hop uses the ordinary operator read. A broken chain has finite cost.
MAX_HOPS = 16
TERMINAL = {"completed", "failed", "abandoned", "superseded"}


def _binding(row, *, observed=False):
    return (row["revision"], row["current_artifact_id" if observed else "artifact_id"],
            row["current_content_sha256" if observed else "candidate_sha256"], row["state"])


def _check_target(work, candidate):
    expected = _binding(candidate)
    if expected[3] in TERMINAL:
        if _binding(work, observed=True) != expected or work.get("result_block_id") != candidate.get("result_block_id"):
            raise ValueError("completed reuse target differs from the reviewed generation or result")
    elif _binding(work, observed=True) != expected:
        if work["revision"] <= expected[0] or not any(
            isinstance(row, dict) and (row.get("revision"), row.get("artifact_id"), row.get("content_sha256"), row.get("state")) == expected
            for row in work.get("timeline", [])
        ):
            raise ValueError("joined target does not retain the generation admitted by the review")


def read_result_block(work, read_blob):
    block = work["result_block_id"]
    sources = [row for row in work["generated_object"]["sources"] if row["ref"] == f"lattice:block/{block}"]
    if len(sources) != 1:
        raise ValueError("retained work does not uniquely bind its result block")
    digest = sources[0]["sha256"]
    result = strict_json_loads(read_blob(digest))
    if (not isinstance(result, dict) or result.get("contract_version") != "CumulativeWorkResult/1.0"
            or result.get("work_id") != work["work_id"] or result.get("outcome") != work["state"]
            or result.get("work_revision") != work["revision"] - 1
            or result.get("result_kind") not in ("result", "negative-result", "failure")
            or not isinstance(result.get("summary"), str) or not isinstance(result.get("content"), str)
            or not isinstance(result.get("evidence_refs"), list)
            or any(not isinstance(ref, str) for ref in result["evidence_refs"])):
        raise ValueError("retained result does not bind the originating work and revision")
    return {"block_id": block, "sha256": digest}, result


def _coverage(work):
    receipt = work["coverage_receipt"]
    if (not isinstance(receipt, dict) or receipt.get("work_id") != work["work_id"]
            or sha256_json(receipt) != work["coverage"]["sha256"]):
        raise ValueError("coverage receipt does not bind the retained work")
    return receipt["candidates"]


def material_evidence(work, refs):
    selected = [ref for ref in refs if ref.startswith("octopus:material:")]
    if not selected:
        return []
    candidates = {row["candidate_ref"]: row.get("result") for row in _coverage(work) if row["candidate_ref"] in selected}
    evidence = []
    for ref in selected:
        version = ref.removeprefix("octopus:material:")
        source = candidates.get(ref)
        entry = {"ref": ref, "version_id": version, "binding": "not-in-original-coverage"}
        if source is not None:
            scope, digest = source["scope"], source["sha256"]
            if (source["id"] != version or not isinstance(scope, str) or not scope
                    or not isinstance(digest, str) or re.fullmatch("[0-9a-f]{64}", digest) is None):
                raise ValueError("material evidence does not bind the exact covered version")
            entry.update(binding="retained-coverage", scope=scope, sha256=digest)
        evidence.append(entry)
    return evidence


def _choices(work):
    refs = work["resolution"]["candidate_refs"]
    candidates = {row["candidate_ref"]: row for row in _coverage(work) if row["candidate_ref"] in refs}
    if not refs or len(candidates) != len(refs):
        raise ValueError("reuse resolution does not bind all of its candidates")
    return [candidates[ref] for ref in refs]


def read_result(client, work_id):
    report = {"contract_version": "CumulativeWorkResultRead/1.0", "requested_work_id": work_id, "path": []}
    visited = set()
    candidate = None
    for _ in range(MAX_HOPS):
        if work_id in visited:
            raise ValueError("retained work resolution repeats a work identity")
        visited.add(work_id)
        work = client.work_get(work_id)
        try:
            if work["contract_version"] != "CumulativeWork/1.0" or work["work_id"] != work_id:
                raise ValueError("work lookup returned a different identity or contract")
            if candidate is not None:
                _check_target(work, candidate)
            report["path"].append({key: work[key] for key in ("work_id", "revision", "state", "current_artifact_id")})
            if work.get("result_block_id"):
                source, result = read_result_block(work, client.blob)
                return report | {"state": "retained-result", "result_source": source, "result": result,
                                 "material_evidence": material_evidence(work, result["evidence_refs"])}
            resolution = work.get("resolution")
            if not resolution or resolution["mode"] != "reuse":
                return report | {"state": "no-retained-result", "work_state": work["state"],
                                 "latest_checkpoint_block_id": work.get("latest_checkpoint_block_id")}
            choices = _choices(work)
            if len(choices) > 1 or choices[0]["source"] != "work-registry":
                next_steps = [{"candidate_ref": row["candidate_ref"], "source": row["source"]} for row in choices]
                return report | {"state": "retained-references", "candidates": next_steps}
            candidate = choices[0]
            work_id = candidate["work_id"]
            if candidate["candidate_ref"] != f"work:{work_id}":
                raise ValueError("reuse reference does not name the bound target work")
        except (KeyError, TypeError) as error:
            raise ValueError("retained work result or resolution is malformed") from error
    raise ValueError(f"retained work resolution exceeds {MAX_HOPS} work lookups")
