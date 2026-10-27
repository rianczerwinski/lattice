"""Current native CLI and detached-restore boundaries; no live services."""
from types import SimpleNamespace
import subprocess
import json

import pytest

from test_restore_qualification import qualifier


@pytest.mark.regression
@pytest.mark.parametrize("inherited_host", ["0.0.0.0", "192.0.2.10"])
def test_restored_server_launch_pins_loopback_despite_inherited_host(tmp_path, monkeypatch, inherited_host):
    monkeypatch.setenv("LATTICE_HOST", inherited_host)
    environment = qualifier._standalone_environment(qualifier.os.environ)
    environment.update({"LATTICE_DATA_DIR": str(tmp_path / "restored"), "LATTICE_PORT": "19011"})
    launched = []
    process = SimpleNamespace(pid=999999999)

    def capture_launch(command, **kwargs):
        launched.append((command, kwargs["env"]))
        return process

    # Exercise the actual launcher; only intercept OS process creation.
    monkeypatch.setattr(qualifier.subprocess, "Popen", capture_launch)
    assert qualifier._server(tmp_path / "lattice", environment, 19011, tmp_path) is process
    assert len(launched) == 1
    command, actual_environment = launched[0]
    assert command[:2] == [str(tmp_path / "lattice"), "serve"]
    assert actual_environment["LATTICE_HOST"] == "127.0.0.1"
    assert actual_environment["LATTICE_DATA_DIR"] == str(tmp_path / "restored")
    assert environment["LATTICE_HOST"] == inherited_host


@pytest.mark.regression
def test_qualification_never_restarts_the_original_service(tmp_path, monkeypatch):
    data = tmp_path / "data"
    data.mkdir()
    (data / "operator-token").write_text("synthetic")
    runtime = tmp_path / "runtime.json"
    runtime.write_text('{"runtime_id":"fixture"}')
    browser = tmp_path / "browser.json"
    browser.write_text('{"project_id":"project","actions":[{"action":"dormant-branch-return","invocation_ids":["parent"]}]}')
    monkeypatch.setattr(qualifier, "_runtime_lattice", lambda _: tmp_path / "lattice")
    monkeypatch.setattr(qualifier, "_wait_health", lambda *a, **k: {"boot_id":"original", "conversation_ready":True, "data_root":str(data), "runtime_id":"fixture"})
    # Stop at first explicit continuation. No provider or CLI operation is run.
    class ReachedContinuation(Exception):
        pass
    monkeypatch.setattr(qualifier, "_project_continuation", lambda *a, **k: (_ for _ in ()).throw(ReachedContinuation()))
    def deny_lifecycle(*a, **k):
        pytest.fail("qualification tried to restart the original service")
    monkeypatch.setattr(qualifier.subprocess, "run", deny_lifecycle)
    from lattice import scheduled_settings
    monkeypatch.setattr(scheduled_settings, "resolve", lambda *a, **k: SimpleNamespace(operator={"capture_limits": {}}, configuration=tmp_path / "operator.json"))
    kwargs = dict(installed_lattice=tmp_path / "lattice", runtime_manifest=runtime, browser_receipt=browser, axisvi_root=tmp_path, base_url="http://fixture.invalid", data_root=data, restored_root=tmp_path / "restored", output=tmp_path / "result.json", timeout=1)
    with pytest.raises(ReachedContinuation):
        qualifier.run(**kwargs)


@pytest.fixture
def online_case(lattice_env, tmp_path, monkeypatch):
    from lattice import cli, snapshot, scheduled_settings
    from lattice.canonical import canonical_bytes
    from test_restore_qualification import _evidence, _complete
    from test_snapshot_active import provider

    evidence = _evidence(lattice_env, tmp_path)
    data = lattice_env["config"].data_root
    (data / "operator-token").write_text("synthetic")
    # Active admitted work may coexist with online capture. Never stop it.
    active, _, _, _ = provider(lattice_env)
    saved = snapshot.create_online_snapshot(data, reason="qualification-current-cli")
    destination = tmp_path / "online-restored"
    browser = json.loads(evidence["browser_path"].read_bytes())
    browser["project_id"] = lattice_env["project"]["project_id"]
    evidence["browser_path"].write_bytes(canonical_bytes(browser))
    executable = tmp_path / ".venv/bin/lattice"
    executable.parent.mkdir(parents=True)
    executable.write_text("fixture, never executed")
    operator = {"contract_version":"BackupOperator/1.0", "source":str(data), "control_root":str(tmp_path / "backup-control"), "reason":"qualification-fixture", "worker_limits":{"wall_seconds":60}, "max_age_seconds":3600, "volume_reservation_required":True, "capture_limits": {"max_spool_bytes": 2 * 1024**3}, "row_limits": {"document_bytes":32 * 1024**2,"row_bytes":128 * 1024}}
    configuration = tmp_path / "operator.json"
    # Native operator settings accept ordinary formatted JSON; exact source
    # binding must preserve those bytes without imposing canonical formatting.
    configuration.write_text(json.dumps(operator, indent=2) + "\n")
    selected = SimpleNamespace(operator=operator, configuration=configuration)
    calls, lifecycle, verifications = [], [], []
    def resolve(runtime=None, *, data_root):
        assert runtime == evidence["runtime_path"].parent
        assert data_root == data
        return selected
    monkeypatch.setattr(scheduled_settings, "resolve", resolve)
    monkeypatch.setattr(qualifier, "_free_port", lambda: 19011)
    def health(url, **kwargs):
        restored = url.endswith(":19011")
        return {"conversation_ready":True,"boot_id":"restored" if restored else "original", "data_root":str(destination if restored else data),"runtime_id":"0.3.1-fixture"}
    monkeypatch.setattr(qualifier, "_wait_health", health)
    def continuation(client, **kwargs):
        if kwargs["parent_id"] == evidence["parent"]["invocation_id"]:
            result = evidence["canonical"]
        else:
            from lattice import Lattice, LatticeConfig, LatticeStore
            config = LatticeConfig(data_root=destination, port=19011, axisvi_root=None)
            store = LatticeStore(config)
            result = _complete(store,Lattice(store),lattice_env["project"]["project_id"],lattice_env["route"],"restored child","exact child",[kwargs["parent_id"]])
        return {"state":"succeeded","invocation_id":result["invocation_id"],"manifest_sha256":result["manifest_sha256"],"parent_invocation_id":kwargs["parent_id"]}
    monkeypatch.setattr(qualifier,"_project_continuation",continuation)
    def server(executable_arg, env, port, logs):
        assert executable_arg == executable.resolve()
        assert not {"AXISVI_ROOT","LATTICE_PUBLIC_URL","LATTICE_FRAME_ORIGINS","LATTICE_WORKFLOW_PACK_ROOTS"}.intersection(env)
        assert env["LATTICE_DATA_DIR"] == str(destination)
        report = json.loads((logs / "recovery-verification.json").read_bytes())
        assert report["restore"]["restore_verified"] is True
        assert report["capture"]["capture_verified"] is True
        verifications.append(report)
        lifecycle.append("isolated-start")
        return SimpleNamespace(pid=999999999)
    monkeypatch.setattr(qualifier,"_server",server)
    monkeypatch.setattr(qualifier,"_stop",lambda _: lifecycle.append("isolated-stop"))
    def native_command(command, *, env, **kwargs):
        assert command[0] == str(executable)
        assert env["LATTICE_DATA_DIR"] == str(data)
        assert env["LATTICE_RUNTIME_ID"] == "0.3.1-fixture"
        calls.append(command)
        args = cli.parser().parse_args(command[1:])
        assert args.runtime == str(evidence["runtime_path"].parent)
        emitted = []
        with monkeypatch.context() as patch:
            patch.setattr(cli,"_emit",lambda value, **kwargs: emitted.append(value))
            patch.setattr(cli.LatticeConfig,"from_environment",lambda: lattice_env["config"])
            if args.command == "backup":
                # Exercise the real command's rejection gate, stopping before its
                # already-qualified worker/wrapper boundary. No subprocess escapes.
                class NativeSettingsReached(Exception):
                    pass
                patch.setattr(scheduled_settings,"resolve",lambda *a, **k: (_ for _ in ()).throw(NativeSettingsReached()))
                with pytest.raises(NativeSettingsReached):
                    cli.command_backup(args)
                emitted.append({"snapshot":str(saved)})
            elif args.command == "restore":
                assert cli.command_restore(args) == 0
            else:
                pytest.fail("unexpected process/lifecycle command: " + repr(command))
        return subprocess.CompletedProcess(command,0,canonical_bytes(emitted[0]),b"")
    monkeypatch.setattr(qualifier.subprocess,"run",native_command)
    monkeypatch.setenv("LATTICE_PUBLIC_URL","https://original.invalid")
    monkeypatch.setenv("LATTICE_FRAME_ORIGINS","https://original.invalid")
    monkeypatch.setenv("LATTICE_WORKFLOW_PACK_ROOTS","/original-only")
    kwargs = dict(installed_lattice=executable, runtime_manifest=evidence["runtime_path"],browser_receipt=evidence["browser_path"],axisvi_root=tmp_path,base_url="http://fixture.invalid",data_root=data,restored_root=destination,output=tmp_path/"qualification.json",timeout=1)
    return SimpleNamespace(kwargs=kwargs, calls=calls,lifecycle=lifecycle,verifications=verifications,env=lattice_env,active=active,saved=saved,destination=destination,configuration=configuration,canonical=evidence["canonical"])


@pytest.mark.oracle
def test_current_native_cli_and_detachment_are_verified_before_isolated_start(online_case):
    case = online_case
    receipt = qualifier.run(**case.kwargs)
    assert [command[1] for command in case.calls] == ["backup","restore"]
    assert "--to" not in case.calls[0]
    assert receipt["contract_version"] == "LatticeRestoreContinuationReceipt/2.0"
    assert receipt["source_state_digest"] != receipt["restored_pre_continuation_state_digest"]
    assert receipt["restored_pre_continuation_state_digest"] != receipt["restored_post_continuation_state_digest"]
    assert receipt["canonical_service_restart_requested"] is False
    assert receipt["canonical_pre_boot_id"] == receipt["canonical_post_boot_id"] == "original"
    assert receipt["restored_service_boot_id"] == "restored"
    assert "pre_restart_boot_id" not in receipt
    assert case.lifecycle == ["isolated-start","isolated-stop"]
    assert case.env["store"].get_attempt(case.active["attempt_id"])["state"] in {"leased","running"}
    verification = case.verifications[0]
    assert verification["inventory_limits"]["document_bytes"] == 32 * 1024**2
    assert verification["validation_limits"]["spool_bytes"] == 2 * 1024**3
    assert json.loads(case.kwargs["output"].read_bytes()) == receipt


@pytest.mark.regression
@pytest.mark.parametrize("fault", ["capture","detached"])
def test_independent_verification_refuses_before_start_even_if_cli_reports_success(online_case,monkeypatch,fault):
    from lattice.snapshot_verification import SnapshotValidationError
    case=online_case
    if fault == "capture":
        original = qualifier._verify_online_recovery
        def corrupt(snapshot_root,restored_root,**kwargs):
            # Damage a real captured required blob; CLI success is not an oracle.
            digest=case.canonical["output_block"]["content_sha256"]
            path=snapshot_root/"blobs"/digest[:2]/digest
            assert path.is_file(), "corruption fixture must damage an existing captured object"
            path.write_bytes(b"corrupt captured bytes")
            return original(snapshot_root,restored_root,**kwargs)
        monkeypatch.setattr(qualifier,"_verify_online_recovery",corrupt)
    else:
        original=qualifier._verify_online_recovery
        def mutate(snapshot_root,restored_root,**kwargs):
            pointer=restored_root/"acceptance/historical-restore.json"
            pointer.write_bytes(b"{}")
            return original(snapshot_root,restored_root,**kwargs)
        monkeypatch.setattr(qualifier,"_verify_online_recovery",mutate)
    with pytest.raises((SnapshotValidationError,OSError)):
        qualifier.run(**case.kwargs)
    assert case.lifecycle == []
    assert not case.kwargs["output"].exists()


@pytest.mark.contract
@pytest.mark.parametrize("fault",["recovering","wrong-root","wrong-runtime"])
def test_not_ready_or_wrong_service_refuses_before_continuation(online_case,monkeypatch,fault):
    case=online_case
    real=qualifier._wait_health
    def unhealthy(*args,**kwargs):
        value=real(*args,**kwargs)
        if fault == "recovering":
            value["conversation_ready"]=False
        elif fault == "wrong-root":
            value["data_root"]="/unrelated"
        else:
            value["runtime_id"]="unrelated-runtime"
        return value
    monkeypatch.setattr(qualifier,"_wait_health",unhealthy)
    monkeypatch.setattr(qualifier,"_project_continuation",lambda *a,**k: pytest.fail("continuation before readiness"))
    with pytest.raises(qualifier.RestoreQualificationFailure,match="recovering, held"):
        qualifier.run(**case.kwargs)
    assert case.calls == []
    assert case.lifecycle == []


@pytest.mark.oracle
def test_two_valid_generations_cannot_be_substituted_for_each_other(online_case):
    from lattice import snapshot
    from lattice.backup_recovery import limits
    case=online_case
    snapshot.restore_snapshot(case.saved,case.destination)
    different=snapshot.create_online_snapshot(case.env["config"].data_root,reason="different-qualified-generation")
    rows,validation=limits(json.loads(case.configuration.read_bytes()))
    with pytest.raises(qualifier.RestoreQualificationFailure,match="different capture"):
        qualifier._verify_online_recovery(different,case.destination,inventory_limits=rows,validation_limits=validation,operator_config=case.configuration)


@pytest.mark.contract
def test_health_waits_for_recovery_readiness_without_real_network(monkeypatch):
    from io import BytesIO
    responses=iter([{"status":"ok","conversation_ready":False,"boot_id":"boot"},{"status":"ok","conversation_ready":True,"boot_id":"boot"}])
    seen=[]
    def response(*args,**kwargs):
        value=next(responses)
        seen.append(value)
        return BytesIO(json.dumps(value).encode())
    monkeypatch.setattr(qualifier.urllib.request,"urlopen",response)
    monkeypatch.setattr(qualifier.time,"sleep",lambda _: None)
    assert qualifier._wait_health("http://fixture.invalid",timeout=1)["conversation_ready"] is True
    assert len(seen) == 2


@pytest.mark.regression
@pytest.mark.parametrize("fault",["timeout","active"])
def test_isolated_service_is_retained_when_continuation_or_idle_state_is_unresolved(online_case,monkeypatch,fault):
    from lattice import Lattice, LatticeConfig, LatticeStore
    from test_snapshot_active import provider
    case=online_case
    original=qualifier._project_continuation
    def continuation(*args,**kwargs):
        if kwargs["parent_id"] == case.canonical["invocation_id"]:
            if fault == "timeout":
                raise TimeoutError("own continuation outcome unknown")
            result=original(*args,**kwargs)
            config=LatticeConfig(data_root=case.destination,axisvi_root=None)
            store=LatticeStore(config)
            provider({**case.env,"config":config,"store":store,"lattice":Lattice(store)},label="new-active-child")
            return result
        return original(*args,**kwargs)
    monkeypatch.setattr(qualifier,"_project_continuation",continuation)
    with pytest.raises(qualifier.RestoreQualificationFailure,match="requires inspection") as refused:
        qualifier.run(**case.kwargs)
    assert isinstance(refused.value.__cause__,TimeoutError if fault == "timeout" else qualifier.RestoreQualificationFailure)
    assert case.lifecycle == ["isolated-start"]
    assert not case.kwargs["output"].exists()
    identities=list(case.kwargs["output"].parent.glob("restore-service-*/service.json"))
    assert len(identities) == 1
    assert json.loads(identities[0].read_bytes())["data_root"] == str(case.destination)
