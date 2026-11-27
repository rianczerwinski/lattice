from copy import deepcopy
import os
from typing import get_args
from uuid import uuid4

import pytest

from lattice import Lattice, LatticeConfig, LatticeStore
from lattice.canonical import sha256_bytes
from lattice.contracts import (
    ContextAssemblyV1,
    DirectActorBinding,
    DraftCreate,
    InvocationBatchCreateV1,
    InvocationBatchPreviewV1,
    InvocationSpecV1,
    ProjectCreate,
    ProviderRoute,
)
from lattice.execution import DEFAULT_ADAPTERS
from lattice.manifest_reader import ManifestVerificationError, verify_preview_rendering
from lattice.store import LatticeConflict


@pytest.mark.parametrize("adapter", [adapter for adapter in DEFAULT_ADAPTERS if adapter.harness in get_args(ProviderRoute.model_fields["harness"].annotation)], ids=lambda adapter: adapter.harness)
def test_standing_instructions_across_provider_assembly(tmp_path, adapter):
    source = tmp_path / "operator.md"
    policy = "Owner approves changes within the existing scope.\n"
    source.write_text("<!-- LOCAL_PATH_CANARY -->\n\n" + policy)
    store = LatticeStore(LatticeConfig(data_root=tmp_path / "data", axisvi_root=None, operator_instructions_file=source))
    lattice = Lattice(store)
    project = store.create_project(ProjectCreate(title="Standing instructions fixture"))
    route = ProviderRoute(provider=adapter.provider_code, harness=adapter.harness, model=adapter.model_code, effort=adapter.supported_efforts[0])
    draft = lattice.invoke(DraftCreate(project_id=project["project_id"], actor_binding=DirectActorBinding(), prompt="A separate request", route=route))
    manifest, sent = lattice.compositor.compile(draft, preview=True)
    actual_content = manifest["provider_boundary"]["operator_instructions"]
    assert actual_content["content"] == policy
    assert actual_content["source_sha256"] == sha256_bytes(source.read_bytes())
    assert sent.count(policy.rstrip().encode()) == 1
    assert b"LOCAL_PATH_CANARY" not in sent
    assert sent.index(policy.rstrip().encode()) < sent.index(b"A separate request")

    contents = {item["block_id"]: store.blobs.get(item["sha256"]) for item in manifest["segments"]}
    verify_preview_rendering(manifest, sent, contents)
    missing = deepcopy(manifest)
    del missing["provider_boundary"]["operator_instructions"]
    with pytest.raises(ManifestVerificationError, match="does not reconstruct"):
        verify_preview_rendering(missing, sent, contents)

    invocation = lattice.seal(draft["draft_id"])
    source.write_text("A different policy for future invocations.\n")
    assert lattice.inspect(invocation["invocation_id"])["compiled_prompt"] == sent.decode()
    source.unlink()
    with pytest.raises(LatticeConflict, match="operator instructions unavailable"):
        lattice.compositor.compile(draft, preview=True)
    os.mkfifo(source)
    with pytest.raises(LatticeConflict, match="must be a regular file"):
        lattice.compositor.compile(draft, preview=True)


def test_policy_change_requires_a_fresh_batch_preview(tmp_path, lattice_env, monkeypatch):
    source = tmp_path / "operator.md"
    source.write_text("First policy.\n")
    monkeypatch.setenv("LATTICE_DATA_DIR", str(tmp_path / "data"))
    link = tmp_path / "data" / "operator-instructions.md"
    link.symlink_to(source)
    config = LatticeConfig.from_environment()
    assert config.operator_instructions_file == link
    store = LatticeStore(config)
    lattice = Lattice(store)
    assembly = ContextAssemblyV1(project_id=lattice_env["project"]["project_id"], actor_binding=DirectActorBinding(), prompt="Existing project")
    request = InvocationBatchPreviewV1(batch_id=f"batch_{uuid4().hex}", specifications=[InvocationSpecV1(spec_id="policy", assembly=assembly, route=lattice_env["route"])])
    first = lattice.preview_invocation_batch(request)
    assert "First policy." in first["members"][0]["compiled_prompt_preview"]
    source.write_text("Second policy.\n")
    previous = InvocationBatchCreateV1(
        batch_id=request.batch_id,
        specifications=request.specifications,
        idempotency_key="policy-preview",
        expected_preview_sha256=first["preview_sha256"],
        confirmed_reason_sha256s=[reason["reason_sha256"] for reason in first["confirmation_reasons"]],
    )
    with pytest.raises(LatticeConflict, match="batch preview changed"):
        lattice.create_invocation_batch(previous)
    next_preview = lattice.preview_invocation_batch(request)
    result = lattice.create_invocation_batch(previous.model_copy(update={"expected_preview_sha256": next_preview["preview_sha256"]}))
    assert "Second policy." in lattice.inspect(result["invocation_ids"][0])["compiled_prompt"]
