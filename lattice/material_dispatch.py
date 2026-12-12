"""Reopen a retained Octopus request at provider dispatch."""

import base64
import hashlib
import subprocess

from .canonical import canonical_bytes, stamp, strict_json_loads
from .contracts import ExecutionSubmissionV1
from .execution import ProcessCancelled, ProcessOutputLimit, SubscriptionInvocationFailed, run_bounded
from .material_corpus import resolve_materials_reader


# Match the owner service ceiling for a retained processing request. Replies
# carry base64 and one bounded catalogue metadata record.
MAX_REQUEST_BYTES = 2 * 1024 * 1024
MAX_REPLY_BYTES = 4 * ((MAX_REQUEST_BYTES + 2) // 3) + 128 * 1024
READ_SECONDS = 5


def authorize_material_dispatch(submission: ExecutionSubmissionV1, base_url: str, *, cancel_event=None) -> dict:
    authority = submission.material_authority
    if authority is None:
        raise ValueError("material dispatch requires a retained source binding")
    fields = {"version_id": authority.version_id, "expected_sha256": authority.sha256}
    frames = [
        dict(fields, operation="describe", request_id=0),
        dict(fields, operation="open", request_id=1, max_bytes=MAX_REQUEST_BYTES),
    ]
    encoded = b"".join(canonical_bytes(frame) + b"\n" for frame in frames).decode("utf-8")
    try:
        binary = resolve_materials_reader()
        argv = [binary, "--base-url", base_url, "--timeout", str(READ_SECONDS), "reader"]
        argv.extend("--scope=" + scope for scope in authority.scopes)
        result = run_bounded(argv, input_text=encoded, timeout=READ_SECONDS + 2,
                             max_output_bytes=MAX_REPLY_BYTES, cancel_event=cancel_event)
    except ProcessCancelled as error:
        raise SubscriptionInvocationFailed("operator_interruption", "Cancelled before material dispatch") from error
    except (OSError, subprocess.TimeoutExpired, ProcessOutputLimit) as error:
        raise SubscriptionInvocationFailed("material_authority_unavailable",
                                            "The current source check did not complete") from error
    try:
        if result.returncode != 0:
            raise ValueError("reader exited without a complete source check")
        replies = [strict_json_loads(line) for line in result.stdout.split("\n") if line.strip()]
        if len(replies) != 2 or any(not isinstance(reply, dict) or type(reply.get("request_id")) is not int
                                    or reply["request_id"] != index for index, reply in enumerate(replies)):
            raise ValueError("reader reply did not bind both requests")
        for reply in replies:
            if reply.get("outcome") == "failed" and reply.get("code") == "MATERIAL_UNAVAILABLE":
                raise SubscriptionInvocationFailed("material_authority_denied",
                                                    "The retained request or a source is no longer available")
            if reply.get("outcome") != "succeeded" or not isinstance(reply.get("result"), dict):
                raise ValueError("reader did not verify the retained source")
        details, opened = (reply["result"] for reply in replies)
        if ((details.get("contract"), details.get("id"), details.get("sha256"),
             details.get("producer"), details.get("kind"))
                != ("MaterialVersion/1", authority.version_id, authority.sha256, "material-processing", "processing-request")
                or details.get("scope") not in authority.scopes
                or (opened.get("contract"), opened.get("state"), opened.get("version_id"), opened.get("sha256"))
                != ("MaterialReaderContent/1", "retained", authority.version_id, authority.sha256)):
            raise ValueError("reader returned a different material binding")
        raw = base64.b64decode(opened["content_base64"], validate=True)
        if (len(raw) > MAX_REQUEST_BYTES or len(raw) != details.get("byte_length")
                or hashlib.sha256(raw).hexdigest() != authority.sha256):
            raise ValueError("reader bytes differ from the retained request")
        envelope = strict_json_loads(raw)
        if (not isinstance(envelope, dict) or envelope.get("contract") != "MaterialProcessingRequest/1"
                or envelope.get("scope") != details["scope"]):
            raise ValueError("retained material is not a processing request")
        native_request = envelope["native_request"]
        if not isinstance(native_request, dict) or "material_authority" in native_request:
            raise ValueError("retained material already contains a launch attachment")
        native = ExecutionSubmissionV1.model_validate(native_request | {"material_authority": authority})
        if native.model_dump(mode="json") != submission.model_dump(mode="json"):
            raise ValueError("retained material does not bind the sealed submission")
    except (ValueError, KeyError, TypeError, RecursionError) as error:
        raise SubscriptionInvocationFailed("material_authority_unavailable",
                                            "The source reply did not bind the exact sealed request") from error
    return {"contract": "MaterialDispatchObservation/1.0",
            "source": authority.model_dump(mode="json"), "operation_key": submission.operation_key, "checked_at": stamp()}
