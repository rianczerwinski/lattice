"""Official subscription-CLI adapters for isolated, structured model calls."""

from __future__ import annotations

import json
import hashlib
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor
from collections.abc import Callable
from dataclasses import dataclass, replace
from pathlib import Path
from typing import TYPE_CHECKING, Any

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError

from .checkpoint import bind_request
from .journal import create_run_journal, finish_run_journal
from .process import MAX_MODEL_OUTPUT_BYTES, ProcessCancelled, ProcessOutputLimit, run_bounded
from .sdk_runner import NativeSDKFailure, run_native_approval
from .providers import antigravity, claude, codex, grok, muse

if TYPE_CHECKING:
    from .native_approval import NativeApprovalCallback


FAILURE_KINDS = {
    "authentication",
    "subscription_exhausted",
    "rate_limit",
    "outage",
    "timeout",
    "malformed_output",
    "policy_refusal",
    "material_authority_denied",
    "material_authority_unavailable",
    "semantic_failure",
    "operator_interruption",
    "harness_failure",
    "tool_permission_denied",
    "output_limit",
    "context_limit",
}

MAX_SCHEMA_BYTES = 1024 * 1024
MAX_CANDIDATE_NODES = 10000
MAX_MODEL_INPUT_BYTES = 64 * 1024 * 1024

# These are provider-owned feature gates whose presence would make a
# compiled-fresh context materially broader than the request and manifest say.
# Keep this list explicit: a renamed or removed Codex feature must fail the
# compatibility probe and be requalified, not silently disappear from policy.
CODEX_DISABLED_FEATURES = codex.CODEX_DISABLED_FEATURES
CODEX_REQUIRED_EXEC_OPTIONS = codex.CODEX_REQUIRED_EXEC_OPTIONS
CLAUDE_REQUIRED_OPTIONS = claude.CLAUDE_REQUIRED_OPTIONS


class SubscriptionRouteUnavailable(RuntimeError):
    """An official consumer-subscription CLI route is not operational."""


class SubscriptionInvocationFailed(RuntimeError):
    """A subscription CLI invocation ended without a valid structured response."""

    def __init__(self, kind: str, message: str, *, journal: Path | None = None,
                 diagnostic_code: str | None = None) -> None:
        if kind not in FAILURE_KINDS:
            raise ValueError(f"unsupported provider failure kind: {kind}")
        super().__init__(message)
        self.kind = kind
        self.journal = journal
        self.diagnostic_code = diagnostic_code


@dataclass(frozen=True)
class ProviderProfile:
    provider_code: str
    harness: str
    executable: str
    model_code: str
    response_mode: str
    isolation: tuple[str, ...]
    proof_limits: tuple[str, ...] = ()
    qualified_profiles: tuple[str, ...] = ("compiled-fresh",)
    exact_context_qualified: bool = True
    qualification_blocker: str | None = None
    supported_models: tuple[str, ...] = ()
    supported_efforts: tuple[str, ...] = ("low", "medium", "high", "xhigh", "max", "ultra")
    capability_compiler: str = "lattice-execution-policy/1"
    parser_revision: str = "lattice-structured-response/1"

    @property
    def cli(self) -> str:
        """Compatibility name for the harness identity stored in legacy manifests."""

        return self.harness

    @property
    def profile_id(self) -> str:
        encoded = json.dumps(self.definition(include_identity=False), ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return f"provider-profile:{hashlib.sha256(encoded).hexdigest()}"

    def definition(self, *, include_identity: bool = True) -> dict[str, Any]:
        value = {
            "contract_version": "ProviderProfile/1.0",
            "provider_code": self.provider_code,
            "harness": self.harness,
            "official_cli": self.executable,
            "default_model": self.model_code,
            "supported_models": list(self.supported_models or (self.model_code,)),
            "supported_efforts": list(self.supported_efforts),
            "auth_surface": "consumer_subscription_cli",
            "response_mode": self.response_mode,
            "isolation": list(self.isolation),
            "proof_limits": list(self.proof_limits),
            "qualified_profiles": list(self.qualified_profiles),
            "exact_context_qualified": self.exact_context_qualified,
            "qualification_blocker": self.qualification_blocker,
            "capability_compiler": self.capability_compiler,
            "parser_revision": self.parser_revision,
        }
        if include_identity:
            value["profile_id"] = self.profile_id
        return value

    def select_model(self, model: str) -> "ProviderProfile":
        if model not in (self.supported_models or (self.model_code,)):
            raise SubscriptionRouteUnavailable(f"{self.provider_code} profile does not admit model {model!r}")
        return ProviderProfile(**{**self.__dict__, "model_code": model})


SubscriptionAdapter = ProviderProfile


DEFAULT_ADAPTERS = (
    ProviderProfile(
        "anthropic",
        "claude",
        "claude",
        "opus",
        "claude_json_envelope",
        (
            "temporary-working-directory",
            "safe-mode",
            "empty-setting-sources",
            "empty-mcp-config",
            "tools-disabled",
            "browser-disabled",
            "session-persistence-disabled",
        ),
        ("provider-managed system context and admin policy are not byte-disclosed",),
        ("compiled-fresh", "research-fresh", "workspace-agent", "native-continuation"),
        supported_models=(
            "opus",
            "claude-opus-5-5",
            "claude-opus-5",
            "claude-opus-4-8",
            "claude-opus-4-6",
            "sonnet",
            "claude-sonnet-5-5",
            "claude-sonnet-5",
            "claude-sonnet-4-6",
            "haiku",
            "claude-haiku-5-5",
            "claude-haiku-4-5",
            "claude-haiku-4-5-20251001",
            "fable",
            "claude-fable-5-2",
            "claude-fable-5-1",
            "claude-fable-5",
        ),
        capability_compiler="lattice-claude-web-permissions/2",
        parser_revision="lattice-claude-research-transcript/3",
    ),
    ProviderProfile(
        "openai",
        "codex",
        "codex",
        "gpt-5.6-sol",
        "output_file",
        (
            "temporary-working-directory",
            "ephemeral-session",
            "user-config-disabled",
            "agent-instruction-file-loading-disabled",
            "hooks-disabled",
            "mcp-disabled",
            "plugins-disabled",
            "apps-disabled",
            "memory-disabled",
            "subagents-disabled",
            "read-only-sandbox",
            "shell-tools-disabled",
        ),
        ("provider-managed system context is not byte-disclosed",),
        ("compiled-fresh", "research-fresh", "workspace-agent", "native-continuation"),
        supported_models=("gpt-6.1-sol", "gpt-6-astra", "gpt-6.1-terra", "gpt-6-sol", "gpt-6-luna", "gpt-5.6-sol", "gpt-5.6-terra", "gpt-5.6-luna", "gpt-5.5"),
    ),
    ProviderProfile(
        "google",
        "antigravity",
        "agy",
        "gemini-3.8-flash-high",
        "antigravity_stream_json",
        (
            "temporary-home",
            "subscription-state-copied-owner-only",
            "settings-replaced",
            "filesystem-command-mcp-execute-url-deny-configured",
            "telemetry-disabled",
            "g1-credit-fallback-disabled",
            "terminal-sandbox-requested",
        ),
        (
            "provider-managed system context and macOS keychain behavior are not byte-disclosed",
            "configured permissions and requested sandbox are distinct from exercised enforcement; declared tools do not prove execution",
            "plan-mode enforcement is not claimed; observed CLI ignores plan with slash expansion disabled",
        ),
        ("compiled-fresh", "research-fresh"),
        supported_models=(
            "gemini-4-argon-high",
            "gemini-4-argon-medium",
            "gemini-4-argon-low",
            "gemini-4-hydrogen-xhigh",
            "gemini-4-hydrogen-high",
            "gemini-4-hydrogen-medium",
            "gemini-4-hydrogen-low",
            "gemini-3.8-flash-high",
            "gemini-3.8-flash-medium",
            "gemini-3.8-flash-low",
            "gemini-3.7-flash-high",
            "gemini-3.7-flash-medium",
            "gemini-3.7-flash-low",
            "gemini-3.6-flash-high",
            "gemini-3.6-flash-medium",
            "gemini-3.6-flash-low",
            "gemini-3.1-pro-high",
            "gemini-3.1-pro-low",
        ),
        supported_efforts=("low", "medium", "high", "xhigh"),
        capability_compiler="antigravity-isolation/2",
        parser_revision="antigravity-stream-json/2",
    ),
    ProviderProfile(
        "moonshot",
        "kimi",
        "kimi",
        "k3",
        "json_stdout",
        ("temporary-working-directory", "tools-disabled", "session-persistence-disabled"),
        ("no official subscription-authenticated local CLI has been qualified",),
        (),
        False,
        "no official subscription-authenticated local CLI has been qualified",
        supported_models=("k3", "k3-256k", "kimi-for-coding", "kimi-for-coding-highspeed"),
    ),
    ProviderProfile(
        "xai",
        "grok",
        "grok",
        "grok-4.5",
        "json_stdout",
        (
            "temporary-working-directory",
            "tools-disabled",
            "web-disabled",
            "subagents-disabled",
            "memory-disabled",
        ),
        ("provider-managed system context is not byte-disclosed",),
        ("compiled-fresh", "research-fresh"),
        supported_models=("grok-4.7", "grok-4.7-build-fast", "grok-4.6", "grok-4.5"),
        supported_efforts=("high",),
        capability_compiler="grok-isolation/1",
        parser_revision="grok-structured-output/1",
    ),
    ProviderProfile(
        "meta",
        "muse",
        "muse",
        "muse-spark-1.3-contributor",
        "muse_jsonl",
        (
            "native-config-root-censused-and-execution-settings-overridden",
            "isolated-data-cache-state-and-workspace",
            "owner-only-device-code-oauth-metadata",
            "keychain-backed-subscription-session",
            "developer-api-credentials-excluded",
            "foreign-personal-context-disabled",
            "session-persistence-disabled",
            "shell-and-write-tools-disabled",
            "web-tools-gated-by-execution-profile",
            "untrusted-headless-approval",
            "parallel-tool-calls-disabled",
            "single-model-step",
        ),
        (
            "provider-managed system and developer context plus built-in tool schemas are not byte-disclosed",
            "Muse has no native JSON-schema response flag; Lattice appends and journals the exact schema contract in the provider prompt",
        ),
        ("compiled-fresh", "research-fresh"),
        supported_models=("muse-spark-1.3", "muse-spark-1.3-contributor", "muse-spark-1.2", "muse-spark-1.2-contributor"),
        supported_efforts=("low", "medium", "high", "xhigh"),
        capability_compiler="muse-isolation/1",
        parser_revision="muse-jsonl-terminal/1",
    ),
)


# Catalog additions must not rewrite definitions already pinned by conversations.
# Each cohort is immutable; a later model line adds another explicit cohort.
MODEL_ADDITIONS = (replace(next(p for p in DEFAULT_ADAPTERS if p.provider_code == 'openai'),
    model_code='gpt-6.2-sol', supported_models=('gpt-6.2-sol', 'gpt-6.2-astra')),)
CLAUDE_EFFORTS = ('low', 'medium', 'high', 'xhigh', 'max')


EXECUTION_PROFILES = {"compiled-fresh", "research-fresh", "workspace-agent", "workspace-confined", "native-continuation", "conversation-operator"}


def confined_workspace_profile(base: ProviderProfile) -> ProviderProfile:
    if base.provider_code != 'openai':
        raise SubscriptionRouteUnavailable('workspace-confined requires the official Codex route')
    return replace(base, qualified_profiles=('workspace-confined',),
        capability_compiler='codex-workspace-confined/1',
        isolation=tuple(x for x in base.isolation if x not in {'read-only-sandbox', 'shell-tools-disabled'}) + (
            'filesystem-root-denied', 'minimal-runtime-readable', 'native-executable-readable',
            'attempt-private-scratch', 'shared-temporary-directories-denied', 'sandbox-network-disabled'))


def native_text_profile(base: ProviderProfile) -> ProviderProfile:
    """An explicit transport variant; existing structured profile pins stay valid."""
    if base.provider_code == 'xai':
        return replace(base, response_mode='native_json_text',
            qualified_profiles=('compiled-fresh', 'research-fresh'),
            isolation=(*base.isolation, 'native-base-template-with-extended-profile'),
            capability_compiler='grok-native-text/1', parser_revision='grok-native-terminal/1')
    if base.provider_code != 'openai':
        raise SubscriptionRouteUnavailable('native-text requires a qualified Codex or Grok route')
    return replace(base, response_mode='native_output_file',
        qualified_profiles=('compiled-fresh', 'research-fresh'),
        capability_compiler='codex-native-text/1',
        parser_revision='codex-native-terminal/1')


def conversation_operator_profile(base: ProviderProfile) -> ProviderProfile:
    if base.provider_code != 'openai':
        raise SubscriptionRouteUnavailable('conversation-operator requires the official Codex route')
    native = native_text_profile(base)
    return replace(native, qualified_profiles=('conversation-operator',),
        isolation=tuple(x for x in native.isolation if x != 'mcp-disabled') + (
            'attempt-bound-inquiry-tools-only', 'builtin-media-and-computer-tools-disabled', 'host-skills-disabled'),
        capability_compiler='codex-inquiry-tools/1')


def muse_research_profile(base: ProviderProfile) -> ProviderProfile:
    """Add web retrieval without changing any historical Muse profile definition."""
    if base.provider_code != 'meta':
        raise SubscriptionRouteUnavailable('Muse research requires the official Muse route')
    return replace(base, qualified_profiles=('research-fresh',),
        isolation=tuple(x for x in base.isolation if x != 'single-model-step') + (
            'proxy-only-network', 'bounded-64-model-steps'),
        capability_compiler='muse-research-isolation/2')


def claude_current_profile(base: ProviderProfile) -> ProviderProfile:
    return replace(base, supported_efforts=CLAUDE_EFFORTS)


def admitted_provider_profiles(bases=None) -> tuple[ProviderProfile, ...]:
    bases = (*DEFAULT_ADAPTERS, *MODEL_ADDITIONS) if bases is None or bases is DEFAULT_ADAPTERS else bases
    return (*bases, *(native_text_profile(p) for p in bases if p.provider_code in ('openai', 'xai')),
        *(conversation_operator_profile(p) for p in bases if p.provider_code == 'openai'),
        *(confined_workspace_profile(p) for p in bases if p.provider_code == 'openai'),
        *(muse_research_profile(p) for p in bases if p.provider_code == 'meta'),
        *(claude_current_profile(p) for p in bases if p.provider_code == 'anthropic'))


def route_adapter(route: dict[str, Any]) -> ProviderProfile:
    base = next((p for p in DEFAULT_ADAPTERS if p.provider_code == route['provider'] and p.harness == route['harness']), None)
    if base is None:
        raise SubscriptionRouteUnavailable('provider and official CLI route are not qualified together')
    if route['model'] not in (base.supported_models or (base.model_code,)):
        base = next((p for p in MODEL_ADDITIONS if p.provider_code == route['provider'] and
            p.harness == route['harness'] and route['model'] in p.supported_models), base)
    transport = route.get('response_transport', 'structured')
    if route.get('execution_profile') == 'workspace-confined':
        if transport != 'structured':
            raise SubscriptionRouteUnavailable('workspace-confined retains the structured workspace transport')
        return confined_workspace_profile(base).select_model(route['model'])
    if transport == 'native-text':
        base = conversation_operator_profile(base) if route.get('execution_profile') == 'conversation-operator' else native_text_profile(base)
    elif transport != 'structured':
        raise SubscriptionRouteUnavailable('unsupported provider response transport')
    if base.provider_code == 'meta' and route.get('execution_profile') == 'research-fresh':
        # Retained routes explicitly naming the old profile keep its exact compiler.
        if route.get('provider_profile_id') != base.select_model(route['model']).profile_id:
            base = muse_research_profile(base)
    if base.provider_code == 'anthropic' and route.get('provider_profile_id') != base.select_model(route['model']).profile_id:
        base = claude_current_profile(base)
    return base.select_model(route['model'])


CONTINUATION_MODES = {"resume", "fork"}
SANDBOX_MODES = {"read-only", "workspace-write", "provider-permissions"}
APPROVAL_POLICIES = {"never", "on-request"}
CLAUDE_TOOLS = {
    "Bash", "Edit", "Glob", "Grep", "NotebookEdit", "Read", "Task", "WebFetch", "WebSearch", "Write"
}
CLAUDE_PERMISSION = re.compile(r"^[A-Za-z][A-Za-z0-9]*(?:\([^()\r\n,]{1,500}\))?$")


def _cli_version(binary: str) -> str:
    try:
        environment = None
        if Path(binary).name == "muse":
            environment = os.environ.copy()
            environment["MUSE_NO_AUTO_UPDATE"] = "1"
        completed = subprocess.run([binary, "--version"], capture_output=True, text=True, timeout=20, check=False, env=environment)
        lines = (completed.stdout + "\n" + completed.stderr).strip().splitlines()
        return lines[0] if lines else "unreported: empty version response"
    except (OSError, subprocess.TimeoutExpired) as error:
        return f"unreported: {error}"


def _binary_sha256(binary: str) -> str:
    """Hash one stable provider executable or fail if it changes mid-read."""

    path = Path(binary)
    before = path.stat()
    digest = hashlib.sha256()
    byte_count = 0
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
            byte_count += len(chunk)
    after = path.stat()
    before_identity = (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns)
    after_identity = (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns)
    if before_identity != after_identity or byte_count != after.st_size:
        raise OSError(f"provider executable changed while hashing: {path}")
    return digest.hexdigest()


def _codex_capability_probe(binary: str, *, inquiry_tools: bool = False, confined_workspace: bool = False) -> tuple[bool, str]:
    """Confirm the installed CLI still exposes every qualified isolation control."""
    try:
        features = subprocess.run(
            [binary, "features", "list"],
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
        )
        help_result = subprocess.run(
            [binary, "exec", "--help"],
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        return False, f"control-surface probe failed: {error}"
    if features.returncode != 0:
        return False, "codex features list failed"
    if help_result.returncode != 0:
        return False, "codex exec --help failed"
    available_features = {
        line.split(maxsplit=1)[0]
        for line in features.stdout.splitlines()
        if line.strip()
    }
    required_features = set(CODEX_DISABLED_FEATURES)
    if inquiry_tools:
        required_features.update((*codex.INQUIRY_DISABLED_FEATURES, 'skip_host_skill_discovery', 'code_mode_host'))
    missing_features = sorted(required_features - available_features)
    help_text = help_result.stdout + "\n" + help_result.stderr
    missing_options = [option for option in CODEX_REQUIRED_EXEC_OPTIONS if option not in help_text]
    if missing_features or missing_options:
        return False, f"missing features={missing_features}; missing exec options={missing_options}"
    if confined_workspace:
        if sys.platform != 'linux':
            return False, 'workspace-confined requires separately qualified Linux execution'
        try:
            profile_help = subprocess.run([binary, 'help', 'sandbox'], capture_output=True,
                                          text=True, timeout=20, check=False)
        except (OSError, subprocess.TimeoutExpired) as error:
            return False, f'confined permission profile probe failed: {error}'
        if profile_help.returncode != 0 or '--permission-profile' not in profile_help.stdout:
            return False, 'Codex does not expose the required explicit permission-profile control'
    return True, "qualified Codex isolation controls are present"


def _claude_capability_probe(binary: str) -> tuple[bool, str]:
    """Confirm the installed Claude CLI still exposes every enforced control."""

    try:
        help_result = subprocess.run(
            [binary, "--help"],
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        return False, f"control-surface probe failed: {error}"
    if help_result.returncode != 0:
        return False, "claude --help failed"
    help_text = help_result.stdout + "\n" + help_result.stderr
    missing_options: list[str] = []
    for option in CLAUDE_REQUIRED_OPTIONS:
        aliases = {option}
        if option.endswith("-file"):
            aliases.add(option.removesuffix("-file") + "[-file]")
        if not any(alias in help_text for alias in aliases):
            missing_options.append(option)
    if missing_options:
        return False, f"missing options={missing_options}"
    return True, "qualified Claude isolation and continuation controls are present"


def installed_adapter_status(
    adapters: tuple[SubscriptionAdapter, ...] = DEFAULT_ADAPTERS,
    *,
    probe_versions: bool = True,
) -> list[dict[str, Any]]:
    binaries = [shutil.which(adapter.executable) for adapter in adapters]
    initial_digests = [_binary_sha256(binary) if binary and Path(binary).is_file() else None for binary in binaries]
    versions: list[str | None] = [None] * len(adapters)
    if probe_versions:
        present = [(index, binary) for index, binary in enumerate(binaries) if binary]
        with ThreadPoolExecutor(max_workers=max(1, min(4, len(present)))) as executor:
            futures = {index: executor.submit(_cli_version, binary) for index, binary in present}
            for index, future in futures.items():
                versions[index] = future.result()
    result: list[dict[str, Any]] = []
    for adapter, binary, initial_digest, version in zip(adapters, binaries, initial_digests, versions, strict=True):
        binary_sha256 = initial_digest
        operational = None if not probe_versions or not binary else not str(version).startswith("unreported:")
        compatibility: bool | None = None
        compatibility_detail: str | None = None
        if probe_versions and binary and Path(binary).is_file():
            if adapter.provider_code == "openai":
                options = {'inquiry_tools': 'conversation-operator' in adapter.qualified_profiles}
                if 'workspace-confined' in adapter.qualified_profiles:
                    options['confined_workspace'] = True
                compatibility, compatibility_detail = _codex_capability_probe(binary, **options)
            elif adapter.provider_code == "anthropic":
                compatibility, compatibility_detail = _claude_capability_probe(binary)
            elif adapter.provider_code == "google":
                compatibility, compatibility_detail = antigravity.capability_probe(binary, model=adapter.model_code, effort="high", allow_web=False)
            elif adapter.provider_code == "xai":
                compatibility, compatibility_detail = grok.capability_probe(binary, model=adapter.model_code, effort="high", allow_web=False,
                    native_text=adapter.response_mode == 'native_json_text')
            elif adapter.provider_code == "meta":
                research = adapter.capability_compiler == 'muse-research-isolation/2'
                compatibility, compatibility_detail = muse.capability_probe(binary, model=adapter.model_code,
                    effort="high", allow_web=research, **({'research_boundary': True} if research else {}))
            if compatibility is not None:
                operational = bool(operational) and compatibility
            current_binary = shutil.which(adapter.executable)
            current_digest = _binary_sha256(current_binary) if current_binary and Path(current_binary).is_file() else None
            if current_binary != binary or current_digest != initial_digest:
                binary = current_binary
                if not binary or current_digest is None:
                    raise OSError(f"{adapter.provider_code} provider executable disappeared during qualification")
                version = _cli_version(binary)
                operational = not version.startswith("unreported:")
                if adapter.provider_code == "openai":
                    options = {'inquiry_tools': 'conversation-operator' in adapter.qualified_profiles}
                    if 'workspace-confined' in adapter.qualified_profiles:
                        options['confined_workspace'] = True
                    compatibility, compatibility_detail = _codex_capability_probe(binary, **options)
                elif adapter.provider_code == "anthropic":
                    compatibility, compatibility_detail = _claude_capability_probe(binary)
                elif adapter.provider_code == "google":
                    compatibility, compatibility_detail = antigravity.capability_probe(binary, model=adapter.model_code, effort="high", allow_web=False)
                elif adapter.provider_code == "xai":
                    compatibility, compatibility_detail = grok.capability_probe(binary, model=adapter.model_code, effort="high", allow_web=False,
                        native_text=adapter.response_mode == 'native_json_text')
                elif adapter.provider_code == "meta":
                    research = adapter.capability_compiler == 'muse-research-isolation/2'
                    compatibility, compatibility_detail = muse.capability_probe(binary, model=adapter.model_code,
                        effort="high", allow_web=research, **({'research_boundary': True} if research else {}))
                if compatibility is not None:
                    operational = operational and compatibility
                stable_binary = shutil.which(adapter.executable)
                stable_digest = _binary_sha256(stable_binary) if stable_binary and Path(stable_binary).is_file() else None
                if stable_binary != binary or stable_digest != current_digest:
                    raise OSError(f"{adapter.provider_code} provider executable changed repeatedly during qualification")
                binary_sha256 = stable_digest
        additions = MODEL_ADDITIONS if adapters is DEFAULT_ADAPTERS else ()
        available_models = list(dict.fromkeys([*(model for p in additions if
            (p.provider_code, p.harness) == (adapter.provider_code, adapter.harness) for model in p.supported_models),
            *(adapter.supported_models or (adapter.model_code,))]))
        result.append({**adapter.definition(), "available_models": available_models,
            "model_code": adapter.model_code, "binary": binary, "binary_sha256": binary_sha256, "installed": bool(binary), "qualified": bool(binary) and adapter.exact_context_qualified, "operational": operational, "version": version, "control_surface_qualified": compatibility, "control_surface_detail": compatibility_detail})
    return result


_ExecutableIdentity = tuple[str, int, int, int, int, int]
_QualificationKey = tuple[str, _ExecutableIdentity, _ExecutableIdentity | None]
_RUNTIME_QUALIFICATION_CACHE: dict[_QualificationKey, tuple[bool, str]] = {}


def _executable_identity(path: Path) -> _ExecutableIdentity:
    metadata = path.stat()
    return (str(path), metadata.st_dev, metadata.st_ino, metadata.st_size,
            metadata.st_mtime_ns, metadata.st_ctime_ns)


def _runtime_qualification_key(adapter: SubscriptionAdapter) -> _QualificationKey:
    binary = shutil.which(adapter.executable)
    if binary is None:
        raise SubscriptionRouteUnavailable(f"{adapter.provider_code} official CLI is unavailable")
    try:
        launcher = _executable_identity(Path(binary))
        native = None
        if 'workspace-confined' in adapter.qualified_profiles:
            native = _executable_identity(codex.confined_native_executable(binary))
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        raise SubscriptionRouteUnavailable(f'{adapter.provider_code} executable identity is unavailable: {error}') from error
    return adapter.profile_id, launcher, native


def require_current_adapter_qualification(adapter: SubscriptionAdapter) -> None:
    """Fail closed when the executable or qualified control surface has drifted."""
    cache_key = _runtime_qualification_key(adapter)
    cached = _RUNTIME_QUALIFICATION_CACHE.get(cache_key)
    if cached is None:
        status = installed_adapter_status((adapter,), probe_versions=True)[0]
        if cache_key[2] is not None and _runtime_qualification_key(adapter) != cache_key:
            raise SubscriptionRouteUnavailable('workspace-confined executable changed during qualification')
        qualified = bool(status["qualified"] and status["operational"] is True and status["control_surface_qualified"] is not False)
        detail = str(status.get("control_surface_detail") or status.get("version") or "provider qualification failed")
        cached = (qualified, detail)
        _RUNTIME_QUALIFICATION_CACHE[cache_key] = cached
        while len(_RUNTIME_QUALIFICATION_CACHE) > 32:
            _RUNTIME_QUALIFICATION_CACHE.pop(next(iter(_RUNTIME_QUALIFICATION_CACHE)))
    if not cached[0]:
        raise SubscriptionRouteUnavailable(f"{adapter.provider_code} execution boundary is not currently qualified: {cached[1]}")


def validate_execution_policy(
    adapter: SubscriptionAdapter,
    *,
    execution_profile: str = "compiled-fresh",
    session_policy: str | None = None,
    continuation_mode: str | None = None,
    native_session_id: str | None = None,
    tools: list[str] | tuple[str, ...] = (),
    permissions: list[str] | tuple[str, ...] = (),
    workspace: str | Path | None = None,
    sandbox: str = "read-only",
    approval_policy: str = "never",
    network_policy: str = "disabled",
) -> dict[str, Any]:
    """Admit only execution claims the official harness can enforce and report."""
    if not adapter.exact_context_qualified:
        raise SubscriptionRouteUnavailable(adapter.qualification_blocker or f"{adapter.provider_code} exact-context execution is not qualified")
    if execution_profile not in EXECUTION_PROFILES or execution_profile not in adapter.qualified_profiles:
        raise SubscriptionRouteUnavailable(f"{adapter.provider_code} route has not qualified execution profile {execution_profile}")
    expected_session_policy = "visible_native_continuation" if execution_profile == "native-continuation" else "fresh"
    if session_policy is not None and session_policy != expected_session_policy:
        raise SubscriptionRouteUnavailable(f"{execution_profile} requires session policy {expected_session_policy}")
    if sandbox not in SANDBOX_MODES:
        raise SubscriptionRouteUnavailable(f"unsupported sandbox policy {sandbox}")
    if approval_policy not in APPROVAL_POLICIES:
        raise SubscriptionRouteUnavailable(f"unsupported approval policy {approval_policy}")
    if approval_policy == "on-request" and (adapter.provider_code != "anthropic" or execution_profile != "workspace-agent"):
        raise SubscriptionRouteUnavailable("native approval is admitted only for Claude workspace execution")
    if network_policy not in {"disabled", "provider_managed", "declared_allowlist"}:
        raise SubscriptionRouteUnavailable(f"unsupported network policy {network_policy}")

    normalized_tools = list(tools)
    normalized_permissions = list(permissions)
    if len(normalized_tools) != len(set(normalized_tools)) or len(normalized_permissions) != len(set(normalized_permissions)):
        raise SubscriptionRouteUnavailable("tools and permissions must be unique")
    if approval_policy == "on-request" and (normalized_tools != ["Bash"] or normalized_permissions):
        raise SubscriptionRouteUnavailable("native approval requires the exact Bash tool without pre-granted permissions")

    resolved_workspace: str | None = None
    if workspace is not None:
        candidate = Path(workspace)
        if not candidate.is_absolute() or not candidate.is_dir():
            raise SubscriptionRouteUnavailable("workspace must be an existing absolute directory")
        resolved_workspace = str(candidate.resolve())

    if execution_profile == "compiled-fresh":
        if normalized_tools or normalized_permissions or resolved_workspace is not None or network_policy != "disabled" or sandbox != "read-only":
            raise SubscriptionRouteUnavailable("compiled-fresh cannot receive tools, permissions, workspace, network, or write authority")
        if continuation_mode is not None or native_session_id is not None:
            raise SubscriptionRouteUnavailable("compiled-fresh cannot carry provider-session continuation state")
    elif execution_profile == 'conversation-operator':
        if adapter.provider_code != 'openai' or adapter.response_mode != 'native_output_file' or normalized_tools != ['lattice_inquiry']:
            raise SubscriptionRouteUnavailable('conversation-operator requires native Codex and exactly the scoped inquiry gateway')
        if normalized_permissions or resolved_workspace is not None or sandbox != 'read-only' or network_policy != 'disabled' or approval_policy != 'never':
            raise SubscriptionRouteUnavailable('conversation-operator has no ambient permissions, workspace, network or write authority')
        if continuation_mode is not None or native_session_id is not None:
            raise SubscriptionRouteUnavailable('conversation-operator uses portable role history without native ancestry')
    elif execution_profile == "research-fresh":
        if normalized_permissions or resolved_workspace is not None or sandbox != "read-only":
            raise SubscriptionRouteUnavailable("research-fresh cannot receive permissions, workspace, or write authority")
        if continuation_mode is not None or native_session_id is not None:
            raise SubscriptionRouteUnavailable("research-fresh cannot carry provider-session continuation state")
        expected_tools = {
            "anthropic": ["WebSearch", "WebFetch"],
            "openai": ["web_search"],
            "google": ["read_url"],
            "xai": ["web_search", "web_fetch"],
            "meta": ["web_search"],
        }.get(adapter.provider_code)
        if expected_tools is None or normalized_tools != expected_tools or network_policy != "provider_managed":
            raise SubscriptionRouteUnavailable(f"{adapter.provider_code} research-fresh requires its exact qualified web-only tool surface")
    else:
        if resolved_workspace is None:
            raise SubscriptionRouteUnavailable(f"{execution_profile} requires an explicit workspace")
        if execution_profile == "native-continuation":
            if continuation_mode not in CONTINUATION_MODES:
                raise SubscriptionRouteUnavailable("native continuation requires an explicit resume or fork mode")
            if not isinstance(native_session_id, str) or not re.fullmatch(r"[0-9a-fA-F-]{36}", native_session_id):
                raise SubscriptionRouteUnavailable("native continuation requires an observed provider session UUID")
        elif continuation_mode is not None or native_session_id is not None:
            raise SubscriptionRouteUnavailable("workspace-agent starts a new provider session and cannot name an ancestor session")

    if adapter.provider_code == "anthropic":
        if execution_profile in {"workspace-agent", "native-continuation"}:
            if sandbox != "provider-permissions":
                raise SubscriptionRouteUnavailable("Claude workspace execution is bounded by explicit provider tool permissions, not a filesystem sandbox")
            unknown = [tool for tool in normalized_tools if tool not in CLAUDE_TOOLS]
            if unknown:
                raise SubscriptionRouteUnavailable(f"Claude tools are not qualified: {', '.join(unknown)}")
            for permission in normalized_permissions:
                if not CLAUDE_PERMISSION.fullmatch(permission):
                    raise SubscriptionRouteUnavailable(f"Claude permission is not in the admitted grammar: {permission}")
                base = permission.split("(", 1)[0]
                if base not in normalized_tools:
                    raise SubscriptionRouteUnavailable(f"Claude permission {permission} enables an undeclared tool")
            network_capable = bool({"Bash", "WebFetch", "WebSearch"} & set(normalized_tools))
            if network_capable and network_policy != "provider_managed":
                raise SubscriptionRouteUnavailable("Claude network-capable tools require an explicit provider-managed network policy")
            if not network_capable and network_policy != "disabled":
                raise SubscriptionRouteUnavailable("Claude cannot claim network authority without a network-capable tool")
    elif adapter.provider_code == "openai":
        if execution_profile == 'workspace-confined' and (sandbox != 'workspace-write' or network_policy != 'disabled' or approval_policy != 'never'):
            raise SubscriptionRouteUnavailable('workspace-confined requires workspace-write, network disabled and never approval')
        if sandbox == "provider-permissions":
            raise SubscriptionRouteUnavailable("Codex requires its explicit read-only or workspace-write sandbox")
        if normalized_permissions:
            raise SubscriptionRouteUnavailable("Codex permissions are expressed by sandbox and approval policy, not free-form permission strings")
        if execution_profile in {"workspace-agent", "workspace-confined", "native-continuation"} and normalized_tools != ["shell"]:
            if normalized_tools:
                raise SubscriptionRouteUnavailable("Codex workspace execution admits only its sandboxed shell tool surface")
            raise SubscriptionRouteUnavailable("Codex workspace execution must declare its sandboxed shell tool surface")
        if execution_profile == "compiled-fresh" and normalized_tools:
            raise SubscriptionRouteUnavailable("compiled-fresh disables Codex tools")
        if network_policy == "declared_allowlist":
            raise SubscriptionRouteUnavailable("Codex does not expose an exact host allowlist on this route")
    elif execution_profile not in {"compiled-fresh", "research-fresh"}:
        raise SubscriptionRouteUnavailable(f"{adapter.provider_code} workspace and native-session execution are not qualified")

    if execution_profile in {'compiled-fresh', 'conversation-operator'}:
        enforcement = list(adapter.isolation)
    elif execution_profile == "research-fresh":
        enforcement = [
            *(item for item in adapter.isolation if adapter.provider_code != "anthropic" or item != "tools-disabled"),
            "fresh-provider-session",
            "declared-web-only-tool-surface",
            "provider-managed-network",
            "workspace-context-disabled",
        ]
    elif adapter.provider_code == "anthropic":
        enforcement = [
            "safe-mode",
            "empty-setting-sources",
            "empty-mcp-config",
            "browser-disabled",
            "explicit-workspace",
            "declared-provider-tool-surface",
            "declared-provider-permissions",
            "provider-session-persistence",
        ]
    else:
        enforcement = [
            "user-config-disabled",
            "agent-instruction-file-loading-disabled",
            "hooks-disabled",
            "mcp-disabled",
            "plugins-disabled",
            "apps-disabled",
            "memory-disabled",
            "subagents-disabled",
            "explicit-workspace",
            f"sandbox-{sandbox}",
            f"approval-{approval_policy}",
            "declared-provider-tool-surface",
            "provider-session-persistence",
        ]
    if execution_profile == "native-continuation":
        enforcement.append(f"provider-session-{continuation_mode}")
    if execution_profile == 'workspace-confined':
        enforcement.extend(['filesystem-root-denied', 'minimal-runtime-readable',
                            'native-executable-readable', 'attempt-private-scratch',
                            'shared-temporary-directories-denied', 'sandbox-network-disabled'])
    if adapter.provider_code == "anthropic":
        enforcement.extend(["provider-compaction-disabled", "requested-model-allowlist"])
    return {
        "execution_profile": execution_profile,
        "session_policy": expected_session_policy,
        "continuation_mode": continuation_mode,
        "native_session_id": native_session_id,
        "tools": normalized_tools,
        "permissions": normalized_permissions,
        "workspace": resolved_workspace,
        "sandbox": sandbox,
        "approval_policy": approval_policy,
        "network_policy": network_policy,
        "enforcement": enforcement,
    }


def build_command(
    adapter: SubscriptionAdapter,
    *,
    binary: str,
    isolated: Path,
    schema_path: Path,
    output_path: Path,
    effort: str,
    prompt: str,
    system_prompt: str | None = None,
    effective_policy: dict[str, Any] | None = None,
    inquiry_tools: codex.InquiryTools | None = None,
) -> tuple[list[str], str | None, dict[str, Path]]:
    # Command construction is independently testable for declared-but-unqualified
    # adapters. Invocation always validates before reaching this boundary.
    policy = effective_policy or {
        "execution_profile": "compiled-fresh",
        "continuation_mode": None,
        "native_session_id": None,
        "tools": [],
        "permissions": [],
        "workspace": None,
        "sandbox": "read-only",
    }
    if adapter.provider_code == "anthropic":
        # --tools exposes tools; --allowedTools grants their use under dontAsk.
        # The fixed research profile already binds this exact web-only authority.
        interactive = policy.get("approval_policy", "never") == "on-request"
        native_permissions = policy["tools"] if policy["execution_profile"] == "research-fresh" else policy["permissions"]
        system_prompt_path = None
        if system_prompt is not None:
            system_prompt_path = isolated / "system-prompt.txt"
            system_prompt_path.write_text(system_prompt, encoding="utf-8")
            os.chmod(system_prompt_path, 0o600)
        command = [
                binary,
                "--print",
                "--model",
                adapter.model_code,
                "--effort",
                effort,
                "--output-format",
                "stream-json",
                "--input-format",
                "stream-json",
                "--verbose",
                "--include-partial-messages",
                "--json-schema",
                schema_path.read_text(encoding="utf-8"),
                "--safe-mode",
                "--setting-sources",
                "",
                "--settings",
                json.dumps({"autoCompactEnabled": False, "availableModels": [adapter.model_code]}, separators=(",", ":")),
                "--strict-mcp-config",
                "--mcp-config",
                json.dumps({"mcpServers": {}}, separators=(",", ":")),
                "--disable-slash-commands",
                "--tools",
                ",".join(policy["tools"]),
                "--allowedTools",
                ",".join(native_permissions),
                "--permission-mode",
                "default" if interactive else "dontAsk",
                "--no-chrome",
            ]
        if interactive:
            command.extend(["--permission-prompt-tool", "stdio"])
        if system_prompt_path is not None:
            command.extend(["--system-prompt-file", str(system_prompt_path)])
        if policy["execution_profile"] in {"compiled-fresh", "research-fresh"}:
            command.append("--no-session-persistence")
        elif policy["execution_profile"] == "native-continuation":
            command.extend(["--resume", policy["native_session_id"]])
            if policy["continuation_mode"] == "fork":
                command.append("--fork-session")
        return command, prompt if interactive else claude.encode_user_message(prompt), {}
    if system_prompt is not None:
        raise SubscriptionRouteUnavailable(f"{adapter.provider_code} official CLI has no qualified separate system-instruction channel")
    if adapter.provider_code == "openai":
        operator = policy['execution_profile'] == 'conversation-operator'
        confined = policy['execution_profile'] == 'workspace-confined'
        if operator != (inquiry_tools is not None):
            raise SubscriptionRouteUnavailable('conversation-operator requires its executor-bound inquiry tools')
        command = [
                binary,
                "--model",
                adapter.model_code,
                "--cd",
                policy["workspace"] or str(isolated),
                "--strict-config",
                "--config",
                f'model_reasoning_effort="{effort}"',
                "--config",
                f'approval_policy="{policy.get("approval_policy", "never")}"',
                "--config",
                "project_doc_max_bytes=0",
                "--config",
                "hooks={}",
                "--config",
                inquiry_tools.configuration() if operator else "mcp_servers={}",
                "--config",
                "plugins={}",
                "--config",
                "apps={}",
            ]
        if confined:
            try:
                command.extend(codex.confined_workspace_configuration(binary, isolated))
            except (OSError, RuntimeError, subprocess.SubprocessError) as error:
                raise SubscriptionRouteUnavailable(f'workspace-confined is unavailable: {error}') from error
        else:
            command[3:3] = ['--sandbox', policy['sandbox']]
        for feature in CODEX_DISABLED_FEATURES:
            command.extend(["--disable", feature])
        if operator:
            for feature in codex.INQUIRY_DISABLED_FEATURES:
                command.extend(['--disable', feature])
            command.extend(['--enable', 'skip_host_skill_discovery', '--enable', 'code_mode_host'])
        if policy["execution_profile"] == "compiled-fresh" or adapter.response_mode == 'native_output_file':
            command.extend(["--disable", "shell_tool", "--disable", "unified_exec"])
        if adapter.response_mode == 'native_output_file':
            web = 'live' if policy['execution_profile'] == 'research-fresh' else 'disabled'
            command.extend(['--config', f'web_search="{web}"'])
        command.append("exec")
        if policy["execution_profile"] == "native-continuation":
            command.extend([policy["continuation_mode"], policy["native_session_id"]])
        if policy["execution_profile"] == "compiled-fresh" or adapter.response_mode == 'native_output_file':
            command.append("--ephemeral")
        command.extend([
            "--skip-git-repo-check",
            "--ignore-user-config",
            "--ignore-rules",
            "--json",
            "--output-last-message",
            str(output_path),
            "-",
        ])
        if adapter.response_mode != 'native_output_file':
            command[-1:-1] = ['--output-schema', str(schema_path)]
        return command, prompt, {"structured-output": output_path}
    if adapter.provider_code == "google":
        raise SubscriptionRouteUnavailable("Antigravity command construction requires its isolated subscription-home boundary")
    if adapter.provider_code == "xai":
        raise SubscriptionRouteUnavailable("Grok command construction requires its isolated subscription-OIDC boundary")
    if adapter.provider_code == "meta":
        raise SubscriptionRouteUnavailable("Muse command construction requires its isolated Meta subscription-OAuth boundary")
    raise SubscriptionRouteUnavailable(
        f"{adapter.provider_code} has no qualified official subscription CLI adapter"
    )


def _provider_terminal_result(stdout: str) -> dict[str, Any] | None:
    """Select one native result from JSON or JSONL, excluding prior context."""
    try:
        terminal = json.loads(stdout)
    except (TypeError, ValueError, RecursionError):
        try:
            messages = [json.loads(line) for line in stdout.split("\n") if line.strip()]
        except (TypeError, ValueError, RecursionError):
            return None
        if any(not isinstance(message, dict) for message in messages):
            return None
        results = [message for message in messages if message.get("type") == "result"]
        if len(results) != 1:
            return None
        terminal = results[0]
    return terminal if isinstance(terminal, dict) and terminal.get("type") == "result" else None


def _provider_failure_text(stdout: str, stderr: str) -> str:
    # Claude's JSON result also contains bookkeeping such as
    # subagent_stats.refused. Only its terminal diagnostic may classify a
    # provider refusal; otherwise a transport error can become a false policy
    # refusal and strand an otherwise recoverable invocation.
    diagnostic_stdout = stdout
    terminal = _provider_terminal_result(stdout)
    if terminal is not None:
        diagnostic_stdout = "\n".join(
            str(terminal.get(field) or "")
            for field in ("result", "errors", "terminal_reason")
        )
    else:
        # Codex failure frames carry their own diagnostic. Earlier command or
        # assistant content can contain policy/refusal words without causing
        # the terminal failure. Do not classify those historical words.
        diagnostics = []
        terminal_diagnostic = None
        codex_stream = False
        for line in stdout.split('\n'):
            try:
                record = json.loads(line)
            except (ValueError, RecursionError):
                continue
            if not isinstance(record, dict):
                continue
            kind = record.get('type')
            if isinstance(kind, str) and kind in {'thread.started', 'turn.started', 'turn.completed', 'turn.failed', 'item.started', 'item.updated', 'item.completed'}:
                codex_stream = True
            message = record.get('message') if kind == 'error' else None
            if kind == 'turn.failed' and isinstance(record.get('error'), dict):
                message = record['error'].get('message')
                if isinstance(message, str):
                    terminal_diagnostic = message
            if isinstance(message, str):
                diagnostics.append(message)
        if terminal_diagnostic is not None:
            diagnostic_stdout = terminal_diagnostic
        elif diagnostics:
            diagnostic_stdout = '\n'.join(diagnostics)
        elif codex_stream:
            diagnostic_stdout = ''
    return f"{diagnostic_stdout}\n{stderr}".casefold()


def _codex_input_too_large(stderr: str) -> bool:
    # Official turn/start stderr includes a JSON-RPC data object. Match that
    # boundary, not an arbitrary input_error_code string quoted by a model.
    for line in stderr.split('\n'):
        if not line.startswith('Error: turn/start: turn/start failed:') or ', data: ' not in line:
            continue
        try:
            data = json.loads(line.split(', data: ', 1)[1])
        except (ValueError, RecursionError):
            continue
        if isinstance(data, dict) and data.get('input_error_code') == 'input_too_large':
            return True
    return False


def _provider_api_error_status(stdout: str) -> int | None:
    terminal = _provider_terminal_result(stdout)
    if terminal is None or terminal.get("is_error") is not True:
        return None
    status = terminal.get("api_error_status")
    return status if type(status) is int else None


def _subscription_usage_limit(text: str) -> bool:
    # Native Codex0.169.0 carries both the backend code and displayed label.
    # Only the selected failure diagnostic reaches here, never prior messages.
    return 'usage_limit_reached' in text or 'usage limit reached' in text


def _claude_included_usage_rejected(stdout: str) -> bool:
    """Only a current included-window refusal can refine Claude's generic 429."""
    if '"rate_limit_event"' not in stdout:
        return False
    terminal = _provider_terminal_result(stdout)
    if terminal is None or terminal.get("is_error") is not True:
        return False
    status = terminal.get("api_error_status")
    if type(status) is not int or status != 429:
        return False
    session = terminal.get("session_id")
    if not isinstance(session, str) or not session:
        return False

    latest = None
    try:
        for line in stdout.split("\n"):
            if not line.strip():
                continue
            record = json.loads(line)
            if record.get("type") == "result":
                break
            if record.get("type") == "rate_limit_event" and record.get("session_id") == session:
                latest = record.get("rate_limit_info")
    except (ValueError, RecursionError):
        return False
    # Native overage state describes a separate billing path.
    return (
        isinstance(latest, dict)
        and latest.get("status") == "rejected"
        and latest.get("rateLimitType") in ("five_hour", "seven_day", "seven_day_opus", "seven_day_sonnet")
    )


def provider_failure_diagnostic_code(stdout: str, stderr: str) -> str | None:
    """Expose only a bounded provider cause, never untrusted provider prose."""

    text = _provider_failure_text(stdout, stderr)
    if _codex_input_too_large(stderr):
        return 'input_too_large'
    if 'selected model is at capacity' in text:
        return 'model_capacity'
    if "monthly spend limit" in text:
        return "monthly_spend_limit"
    if _subscription_usage_limit(text) or _claude_included_usage_rejected(stdout):
        return 'subscription_usage_limit'
    if "enotfound" in text or "eai_again" in text:
        return "dns_resolution_failed"
    if "connection refused" in text or "connectionrefused" in text or "econnrefused" in text:
        return "connection_refused"
    if "went to sleep mid-response" in text:
        return "host_sleep_interruption"
    return None


def classify_provider_failure(returncode: int, stdout: str, stderr: str) -> str:
    text = _provider_failure_text(stdout, stderr)
    if any(
        marker in text
        for marker in (
            "fs_permission_denied",
            "operation not permitted",
            "permission denied",
            "invalid policy rule",
            "failed to initialize in-process app-server client",
            "invalid_json_schema",
            "invalid schema for response_format",
            "keychain item for meta is unreadable (os status -50)",
        )
    ):
        return "harness_failure"
    if any(
        marker in text
        for marker in (
            "authentication failed",
            "authentication required",
            "missing meta credentials",
            "login required",
            "log in to continue",
            "please login",
            "please log in",
            "unauthorized",
            "sign in to continue",
            "not logged in",
        )
    ):
        return "authentication"
    if (
        _subscription_usage_limit(text)
        or _claude_included_usage_rejected(stdout)
        or any(marker in text for marker in ("usage balance exhausted", "payment required", "insufficient balance", "insufficient credits", "monthly spend limit"))
    ):
        return "subscription_exhausted"
    if "structured_output_retry_exhausted" in text or "failed to provide valid structured output after" in text:
        return "malformed_output"
    if "incomplete response returned, reason: max_output_tokens" in text:
        return "output_limit"
    if _codex_input_too_large(stderr) or any(marker in text for marker in ('prompt is too long', 'context length exceeded', 'context window exceeded', 'maximum context length')):
        return 'context_limit'
    if "rate limit" in text or "too many requests" in text or "quota" in text or _provider_api_error_status(stdout) == 429:
        return "rate_limit"
    # A socket rejecting the connection is operational, not a refusal of the
    # prompt. Claude can report this in a terminal JSON result with exit code 0.
    if any(marker in text for marker in ("connection refused", "connectionrefused", "econnrefused", "went to sleep mid-response")):
        return "outage"
    if 'selected model is at capacity' in text:
        return 'outage'
    if "policy" in text or "refus" in text or "not allowed" in text:
        return "policy_refusal"
    if "timeout" in text or "timed out" in text:
        return "timeout"
    if returncode != 0:
        return "outage"
    return "malformed_output"


def subscription_environment(source: dict[str, str] | None = None) -> dict[str, str]:
    """Build the minimal process environment needed for file- or keychain-backed consumer login.

    Provider backend selectors, proxy routing, developer credentials, and cloud
    account state are excluded by construction. Consumer OAuth may be read from
    the provider's normal config directory or the one explicitly admitted
    Claude Code subscription token.
    """
    source = os.environ if source is None else source
    exact = {
        "HOME", "PATH", "USER", "LOGNAME", "SHELL", "TMPDIR", "TMP", "TEMP",
        "LANG", "LC_ALL", "LC_CTYPE", "TERM", "COLORTERM", "NO_COLOR",
        "FORCE_COLOR", "SSL_CERT_FILE", "SSL_CERT_DIR", "XDG_CONFIG_HOME",
        "XDG_DATA_HOME", "XDG_CACHE_HOME", "XDG_STATE_HOME", "CODEX_HOME",
        "CLAUDE_CONFIG_DIR", "GEMINI_CLI_HOME", "GROK_CONFIG_DIR",
        "CLAUDE_CODE_OAUTH_TOKEN",
    }
    return {
        name: value
        for name, value in source.items()
        if name in exact or name.startswith("LC_")
    }


def _strict_json_loads(raw: str) -> Any:
    def unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        value: dict[str, Any] = {}
        for key, child in pairs:
            if key in value:
                raise ValueError(f"duplicate JSON object key: {key}")
            value[key] = child
        return value

    def reject_constant(value: str) -> None:
        raise ValueError(f"non-finite JSON number: {value}")

    return json.loads(raw, object_pairs_hook=unique_object, parse_constant=reject_constant)


def _schema_validator(schema: dict[str, Any]) -> Draft202012Validator:
    try:
        encoded = json.dumps(schema, ensure_ascii=False, sort_keys=True, allow_nan=False).encode("utf-8")
    except (TypeError, ValueError, RecursionError) as error:
        raise ValueError(f"response schema is not finite JSON: {error}") from error
    if len(encoded) > MAX_SCHEMA_BYTES:
        raise ValueError(f"response schema exceeds {MAX_SCHEMA_BYTES} bytes")
    stack: list[Any] = [schema]
    visited = 0
    while stack:
        value = stack.pop()
        visited += 1
        if visited > MAX_CANDIDATE_NODES:
            raise ValueError("response schema exceeds its structural node limit")
        if isinstance(value, dict):
            reference = value.get("$ref")
            if isinstance(reference, str) and not reference.startswith("#"):
                raise ValueError("response schema cannot resolve external references")
            stack.extend(value.values())
        elif isinstance(value, list):
            stack.extend(value)
    try:
        Draft202012Validator.check_schema(schema)
    except SchemaError as error:
        raise ValueError(f"invalid Draft 2020-12 response schema: {error.message}") from error
    return Draft202012Validator(schema)


def _json_candidates(value: Any) -> list[dict[str, Any]]:
    found: list[dict[str, Any]] = []
    stack: list[Any] = [value]
    visited = 0
    while stack:
        current = stack.pop()
        visited += 1
        if visited > MAX_CANDIDATE_NODES:
            raise ValueError("provider JSON envelope exceeds its structural node limit")
        if isinstance(current, dict):
            found.append(current)
            nested_values: list[Any] = []
            for key in ("structured_output", "result", "response", "message", "content"):
                nested = current.get(key)
                if isinstance(nested, str):
                    try:
                        nested_values.append(_strict_json_loads(nested))
                    except (json.JSONDecodeError, ValueError, RecursionError):
                        continue
                elif isinstance(nested, (dict, list)):
                    nested_values.append(nested)
            stack.extend(reversed(nested_values))
        elif isinstance(current, list):
            stack.extend(reversed(current))
    return found


def _check_claude_research_permissions(envelope: Any, required_tools: tuple[str, ...]) -> None:
    """Read native terminal metadata, never similarly named model payload fields."""
    if not isinstance(envelope, dict) or envelope.get("type") != "result":
        raise SubscriptionInvocationFailed("malformed_output", "Claude research returned no native terminal result")
    denials = envelope.get("permission_denials", [])
    if not isinstance(denials, list) or any(not isinstance(item, dict) or not isinstance(item.get("tool_name"), str) for item in denials):
        raise SubscriptionInvocationFailed("malformed_output", "Claude returned malformed native permission_denials")
    denied = sorted({item["tool_name"] for item in denials} & set(required_tools))
    if denied:
        raise SubscriptionInvocationFailed("tool_permission_denied", f"Claude denied declared research tools: {', '.join(denied)}; research is blocked, not source evidence unavailable")


def parse_structured_response(
    adapter: SubscriptionAdapter,
    stdout: str,
    output_path: Path,
    schema: dict[str, Any] | None = None,
    max_output_bytes: int = MAX_MODEL_OUTPUT_BYTES,
    required_tools: tuple[str, ...] = (),
) -> dict[str, Any]:
    if isinstance(max_output_bytes, bool) or not isinstance(max_output_bytes, int) or max_output_bytes < 1:
        raise ValueError("max_output_bytes must be a positive integer")
    stdout_bytes = len(stdout.encode("utf-8"))
    if stdout_bytes > max_output_bytes:
        raise SubscriptionInvocationFailed("output_limit", f"provider stdout exceeded {max_output_bytes} bytes")
    texts: list[str] = []
    if adapter.response_mode == "output_file" and output_path.exists():
        size = output_path.stat().st_size
        remaining = max_output_bytes - stdout_bytes
        if size > remaining:
            raise SubscriptionInvocationFailed("output_limit", f"provider structured-output file exceeded {max_output_bytes} bytes")
        content = output_path.read_bytes()
        if len(content) != size or len(content) > remaining:
            raise SubscriptionInvocationFailed("output_limit", "provider structured-output file changed while being read")
        try:
            texts.append(content.decode("utf-8", errors="strict"))
        except UnicodeDecodeError as error:
            raise SubscriptionInvocationFailed("malformed_output", "provider structured-output file was not UTF-8") from error
    texts.append(stdout)
    candidates: list[dict[str, Any]] = []
    for text in texts:
        try:
            envelope = _strict_json_loads(text)
        except (json.JSONDecodeError, ValueError, RecursionError):
            continue
        if adapter.provider_code == "anthropic" and required_tools:
            # Claude's verbose JSON is a transcript array. Earlier tool/source
            # turns are evidence, never substitutes for the terminal answer.
            if isinstance(envelope, list):
                terminals = [item for item in envelope if isinstance(item, dict) and item.get("type") == "result"]
                if len(terminals) != 1 or any(not isinstance(item, dict) for item in envelope) or envelope[-1] is not terminals[0]:
                    raise SubscriptionInvocationFailed("malformed_output", "Claude research transcript requires one final native result")
                envelope = terminals[0]
            _check_claude_research_permissions(envelope, required_tools)
        try:
            candidates.extend(_json_candidates(envelope))
        except (ValueError, RecursionError):
            continue
    if not candidates:
        raise SubscriptionInvocationFailed("malformed_output", "provider returned no JSON object")
    if schema is None:
        return candidates[-1]
    validator = _schema_validator(schema)
    last_error = None
    try:
        for candidate in reversed(candidates):
            last_error = next(validator.iter_errors(candidate), None)
            if last_error is None:
                return candidate
    except RecursionError as error:
        raise SubscriptionInvocationFailed("malformed_output", "provider response exceeded the schema validator's structural depth") from error
    detail = (last_error.message if last_error is not None else "no candidate matched")[:500]
    raise SubscriptionInvocationFailed("malformed_output", f"structured response failed its Draft 2020-12 contract: {detail}")


def parse_claude_sdk_response(stdout: str, schema: dict[str, Any], *, required_tools: tuple[str, ...] = (), expected_model: str | None = None) -> dict[str, Any]:
    """Select only the single final native result, never a nested source object."""
    try:
        messages = [_strict_json_loads(line) for line in stdout.split("\n") if line.strip()]
        if any(not isinstance(message, dict) for message in messages):
            raise ValueError("nonobject native message")
        results = [message for message in messages if message.get("type") == "result"]
        if len(results) != 1:
            raise ValueError("expected exactly one final native result")
        terminal = results[0]
        # The native stream can finish with a passive session-state marker.
        # SDK Query handles this explicitly; it is not a second model turn.
        trailing = messages[messages.index(terminal) + 1:]
        if any(message.get("type") != "system" or message.get("subtype") != "session_state_changed" for message in trailing):
            raise ValueError("native conversation continued after its result")
        if terminal.get("is_error") is not False or terminal.get("subtype") != "success":
            kind = classify_provider_failure(0, stdout, "")
            diagnostic = provider_failure_diagnostic_code(stdout, "") if kind in {
                "outage", "subscription_exhausted", "rate_limit", "context_limit",
            } else None
            message = "Claude native result was not successful"
            if diagnostic:
                message += f" ({diagnostic})"
            raise SubscriptionInvocationFailed(kind, message, diagnostic_code=diagnostic)
        if terminal.get("terminal_reason") not in {None, "completed"} or terminal.get("origin") not in (None, {"kind": "human"}):
            raise ValueError("native result was interrupted or belonged to an injected turn")
        _check_claude_research_permissions(terminal, required_tools)
        if any(message.get('type') == 'system' and message.get('subtype') == 'compact_boundary' for message in messages):
            raise SubscriptionInvocationFailed('policy_refusal', 'Claude performed compaction despite the exact-context route')
        if expected_model and expected_model.startswith('claude-'):
            observed = [message.get('model') for message in messages if message.get('type') == 'system' and message.get('subtype') == 'init']
            observed.extend(message['message']['model'] for message in messages if message.get('type') == 'assistant' and isinstance(message.get('message'), dict) and message['message'].get('model') and not claude.is_synthetic_error(message))
            observed.extend(message['event']['message']['model'] for message in messages if message.get('type') == 'stream_event' and isinstance(message.get('event'), dict) and message['event'].get('type') == 'message_start' and isinstance(message['event'].get('message'), dict) and message['event']['message'].get('model'))
            # A dated release suffix resolves the requested version; an older
            # model family or another minor version is an unauthorized switch.
            if not observed or any(model != expected_model and not re.fullmatch(re.escape(expected_model) + r'-\d{8}', str(model)) for model in observed):
                raise SubscriptionInvocationFailed('policy_refusal', 'Claude exposed a model different from the requested exact version')
        payload = terminal.get("structured_output")
        if payload is None:
            payload = _strict_json_loads(terminal["result"])
        if not isinstance(payload, dict):
            raise ValueError("native terminal payload was not an object")
        failure = next(_schema_validator(schema).iter_errors(payload), None)
        if failure is not None:
            raise ValueError(f"structured response failed its Draft 2020-12 contract: {failure.message[:500]}")
        return payload
    except (KeyError, TypeError, ValueError, RecursionError) as error:
        raise SubscriptionInvocationFailed("malformed_output", f"Invalid Claude native terminal: {error}") from error


def invoke_subscription(
    adapter: SubscriptionAdapter,
    *,
    prompt: str,
    system_prompt: str | None = None,
    schema: dict[str, Any],
    runs_dir: Path,
    subject: str,
    effort: str = "high",
    timeout: float = 600,
    cancel_event: threading.Event | None = None,
    on_chunk: Callable[[str, bytes], None] | None = None,
    on_journal: Callable[[Path], None] | None = None,
    on_input_admitted: Callable[[int, bytes], None] | None = None,
    on_sidecar: Callable[[str, int, bytes, dict], None] | None = None,
    before_launch: Callable[[Path], None] | None = None,
    execution_profile: str = "compiled-fresh",
    session_policy: str | None = None,
    continuation_mode: str | None = None,
    native_session_id: str | None = None,
    tools: list[str] | tuple[str, ...] = (),
    permissions: list[str] | tuple[str, ...] = (),
    workspace: str | Path | None = None,
    sandbox: str = "read-only",
    approval_policy: str = "never",
    network_policy: str = "disabled",
    native_approval_callback: NativeApprovalCallback | None = None,
    output_mode: str | None = None,
    inquiry_tools: codex.InquiryTools | None = None,
    assistant_history: list[tuple[str, str]] | None = None,
) -> tuple[dict[str, Any], Path]:
    history_bytes = sum(len(text.encode("utf-8")) for turn in assistant_history or () for text in turn)
    total_input_bytes = history_bytes + len(prompt.encode("utf-8")) + (len(system_prompt.encode("utf-8")) if system_prompt is not None else 0)
    if assistant_history and (adapter.provider_code != "anthropic" or execution_profile != "compiled-fresh"):
        raise SubscriptionRouteUnavailable("native assistant history requires Claude compiled-fresh execution")
    if total_input_bytes > MAX_MODEL_INPUT_BYTES:
        raise ValueError(f"model input exceeds {MAX_MODEL_INPUT_BYTES} bytes")
    if system_prompt is not None and adapter.provider_code != "anthropic":
        raise SubscriptionRouteUnavailable(f"{adapter.provider_code} official CLI has no qualified separate system-instruction channel")
    _schema_validator(schema)
    native_text = adapter.response_mode in ('native_output_file', 'native_json_text')
    if native_text and output_mode not in {'conversation', 'text', 'markdown'}:
        raise SubscriptionRouteUnavailable('native-text requires a conversation, text or Markdown output contract')
    effective_policy = validate_execution_policy(
        adapter,
        execution_profile=execution_profile,
        session_policy=session_policy,
        continuation_mode=continuation_mode,
        native_session_id=native_session_id,
        tools=tools,
        permissions=permissions,
        workspace=workspace,
        sandbox=sandbox,
        approval_policy=approval_policy,
        network_policy=network_policy,
    )
    if (execution_profile == 'conversation-operator') != (inquiry_tools is not None):
        raise SubscriptionRouteUnavailable('only conversation-operator can receive executor-bound inquiry tools')
    interactive = effective_policy["approval_policy"] == "on-request"
    if interactive and (adapter.provider_code != "anthropic" or native_approval_callback is None or native_approval_callback.cancel is not cancel_event):
        raise SubscriptionRouteUnavailable("native approval execution requires its owned Claude callback and cancellation event")
    if not interactive and native_approval_callback is not None:
        raise SubscriptionRouteUnavailable("a noninteractive route cannot receive an approval callback")
    if adapter.provider_code == 'anthropic' and effort not in CLAUDE_EFFORTS:
        raise SubscriptionRouteUnavailable(f"Claude Code does not accept effort {effort!r}; select a supported effort explicitly")
    if effort not in adapter.supported_efforts:
        raise SubscriptionRouteUnavailable(f"{adapter.provider_code} profile does not admit effort {effort!r}")
    binary = shutil.which(adapter.executable)
    if not binary:
        raise SubscriptionRouteUnavailable(f"official {adapter.executable} CLI is not installed")
    journal = create_run_journal(
        adapter.harness,
        subject=subject,
        model=adapter.model_code,
        effort=effort,
        timeout=timeout,
        runs_dir=runs_dir,
    )
    with tempfile.TemporaryDirectory(prefix=f"lattice-model-{adapter.provider_code}-") as temp:
        isolated = Path(temp)
        transport_schema = codex.provider_schema(schema) if adapter.provider_code == "openai" else schema
        schema_path = isolated / "response.schema.json"
        schema_path.write_text(json.dumps(transport_schema, ensure_ascii=False, sort_keys=True), encoding="utf-8")
        output_path = isolated / "structured-output.json"
        execution_cwd = Path(effective_policy["workspace"]) if effective_policy["workspace"] else isolated
        execution_environment = subscription_environment()
        if execution_profile == 'workspace-confined':
            scratch = isolated / 'tmp'
            scratch.mkdir()
            execution_environment['TMPDIR'] = str(scratch.resolve())
        if inquiry_tools is not None:
            execution_environment[codex.INQUIRY_CAPABILITY_ENV] = inquiry_tools.capability
        if adapter.provider_code == 'anthropic':
            # Official controls disable both automatic and manual compaction.
            # Apply per invocation, not to the user's provider configuration.
            execution_environment['DISABLE_COMPACT'] = '1'
            execution_environment['DISABLE_AUTO_COMPACT'] = '1'
            execution_environment['CLAUDE_CODE_DISABLE_NONSTREAMING_FALLBACK'] = '1'
        provider_prompt = None
        if adapter.provider_code == "google":
            allow_web = effective_policy["execution_profile"] == "research-fresh"
            qualified, detail = antigravity.capability_probe(binary, model=adapter.model_code, effort=effort, allow_web=allow_web)
            if not qualified:
                raise SubscriptionRouteUnavailable(detail)
            command, input_text, execution_cwd, execution_environment, observed_files = antigravity.prepare(
                binary=binary,
                root=isolated,
                model=adapter.model_code,
                effort=effort,
                prompt=prompt,
                schema=schema,
                allow_web=allow_web,
                timeout=timeout,
                log_path=journal.root / "driver.log",
            )
            transcript_capture = antigravity.TranscriptCapture(isolated / "native-state", journal.root)
            observed_files.update(transcript_capture.sidecars())
        elif adapter.provider_code == "xai":
            allow_web = effective_policy["execution_profile"] == "research-fresh"
            qualified, detail = grok.capability_probe(binary, model=adapter.model_code, effort=effort, allow_web=allow_web, native_text=native_text)
            if not qualified:
                raise SubscriptionRouteUnavailable(detail)
            command, input_text, execution_cwd, execution_environment, observed_files = grok.prepare(
                binary=binary,
                root=isolated,
                model=adapter.model_code,
                effort=effort,
                prompt=prompt,
                schema=schema,
                allow_web=allow_web,
                native_text=native_text,
            )
        elif adapter.provider_code == "meta":
            allow_web = effective_policy["execution_profile"] == "research-fresh"
            research_options = ({'research_boundary': True}
                if adapter.capability_compiler == 'muse-research-isolation/2' else {})
            qualified, detail = muse.capability_probe(binary, model=adapter.model_code, effort=effort,
                allow_web=allow_web, **research_options)
            if not qualified:
                raise SubscriptionRouteUnavailable(detail)
            command, input_text, execution_cwd, execution_environment, observed_files, provider_prompt = muse.prepare(
                binary=binary,
                root=isolated,
                model=adapter.model_code,
                effort=effort,
                prompt=prompt,
                schema=schema,
                allow_web=allow_web,
                **research_options,
            )
        else:
            command, input_text, observed_files = build_command(
                adapter,
                binary=binary,
                isolated=isolated,
                schema_path=schema_path,
                output_path=output_path,
                effort=effort,
                prompt=prompt,
                system_prompt=system_prompt,
                effective_policy=effective_policy,
                inquiry_tools=inquiry_tools,
            )
        transcript_sha256 = None
        cli_version = _cli_version(binary)
        if assistant_history:
            transcript = claude.write_handoff_transcript(isolated, assistant_history, model=adapter.model_code, version=cli_version.split()[0])
            command.extend(["--resume", str(transcript), "--fork-session"])
            transcript_sha256 = hashlib.sha256(transcript.read_bytes()).hexdigest()
        if provider_prompt is not None and len(provider_prompt.encode("utf-8")) > MAX_MODEL_INPUT_BYTES:
            raise ValueError(f"compiled provider input exceeds {MAX_MODEL_INPUT_BYTES} bytes")
        streaming_input = None
        if adapter.provider_code == "anthropic" and not interactive:
            assert input_text is not None
            if history_bytes + len(input_text.encode("utf-8")) + (len(system_prompt.encode("utf-8")) if system_prompt else 0) > MAX_MODEL_INPUT_BYTES:
                raise ValueError(f"compiled provider input exceeds {MAX_MODEL_INPUT_BYTES} bytes")
            # Retain both the original text and exact provider-facing wire bytes.
            provider_prompt = input_text
            streaming_input = claude.StreamingInput(input_text)

        def observe_output(channel: str, chunk: bytes) -> None:
            if on_chunk is not None:
                on_chunk(channel, chunk)
            if streaming_input is not None:
                streaming_input.observe(channel, chunk)

        from .provider_evidence import channel_declarations

        bind_request(
            journal,
            prompt=prompt,
            provider_prompt=provider_prompt,
            system_prompt=system_prompt,
            response_format="native-text" if native_text else "json-schema",
            resume_strategy=adapter.harness,
            tool_policy="isolated-subscription-cli",
            metadata={
                "evidence_channels": channel_declarations(journal.root, adapter.provider_code, observed_files, has_input=input_text is not None),
                "adapter": adapter.definition(),
                "schema": transport_schema,
                **({'output_mode': output_mode} if native_text else {}),
                **({'inquiry_scope': inquiry_tools.public_scope()} if inquiry_tools is not None else {}),
                "binary": binary,
                "binary_sha256": _binary_sha256(binary),
                "cli_version": cli_version,
                **({"assistant_history_sha256": transcript_sha256} if transcript_sha256 else {}),
                "isolation": {
                    "working_directory": "explicit-workspace" if effective_policy["workspace"] else "fresh-temporary",
                    "working_directory_path": effective_policy["workspace"] or str(isolated),
                    "environment_policy": "minimal-consumer-subscription",
                    "guarantees": list(effective_policy["enforcement"]),
                },
                "effective_policy": effective_policy,
                "system_instruction_channel": "official-system-prompt-file" if system_prompt is not None else None,
                **({"provider_prompt_format": "claude-stream-json-user/1", "stdin_eof_policy": "after-complete-native-result-or-invalid-frame"} if streaming_input is not None else {}),
            },
        )
        if on_journal is not None:
            on_journal(journal.root)
        if before_launch is not None:
            try:
                before_launch(journal.root)
            except SubscriptionInvocationFailed as error:
                status = "interrupted" if error.kind == "operator_interruption" else "failed"
                finish_run_journal(journal, status, failure_kind=error.kind)
                raise SubscriptionInvocationFailed(error.kind, str(error), journal=journal.root) from error
        try:
            result = run_native_approval(
                command, prompt=input_text, timeout=timeout,
                cwd=execution_cwd, env=execution_environment,
                journal_root=journal.root, cancel_event=cancel_event,
                approval=native_approval_callback, on_chunk=on_chunk,
                on_input_admitted=on_input_admitted,
            ) if interactive else run_bounded(
                command,
                timeout=timeout,
                **({"input_messages": streaming_input.messages} if streaming_input is not None else {"input_text": input_text}),
                cwd=execution_cwd,
                env=execution_environment,
                stdout_journal=journal.stdout,
                stderr_journal=journal.stderr,
                observed_files=observed_files,
                cancel_event=cancel_event,
                on_chunk=observe_output,
                on_input_admitted=on_input_admitted,
                on_sidecar=on_sidecar,
            )
        except subprocess.TimeoutExpired as error:
            finish_run_journal(journal, "timeout", failure_kind="timeout")
            raise SubscriptionInvocationFailed(
                "timeout", f"{adapter.provider_code} timed out", journal=journal.root
            ) from error
        except KeyboardInterrupt as error:
            finish_run_journal(journal, "interrupted", failure_kind="operator_interruption")
            raise SubscriptionInvocationFailed(
                "operator_interruption", "operator interrupted model call", journal=journal.root
            ) from error
        except ProcessCancelled as error:
            finish_run_journal(journal, "interrupted", failure_kind="operator_interruption")
            raise SubscriptionInvocationFailed(
                "operator_interruption", "operator cancelled model call", journal=journal.root
            ) from error
        except ProcessOutputLimit as error:
            finish_run_journal(journal, "failed", failure_kind="output_limit", max_output_bytes=error.max_output_bytes)
            raise SubscriptionInvocationFailed(
                "output_limit", f"{adapter.provider_code} output capture exceeded {error.max_output_bytes} bytes", journal=journal.root
            ) from error
        except NativeSDKFailure as error:
            finish_run_journal(journal, "failed", failure_kind="harness_failure", error=str(error))
            raise SubscriptionInvocationFailed("harness_failure", str(error), journal=journal.root) from error
        except OSError as error:
            finish_run_journal(journal, "failed", failure_kind="harness_failure")
            raise SubscriptionInvocationFailed(
                "harness_failure",
                f"{adapter.provider_code} execution or output capture failed: {error}",
                journal=journal.root,
            ) from error
        if result.returncode != 0:
            kind = classify_provider_failure(result.returncode, result.stdout, result.stderr)
            diagnostic = provider_failure_diagnostic_code(result.stdout, result.stderr) if kind in {"outage", "subscription_exhausted", "rate_limit", "context_limit"} else None
            finish_run_journal(
                journal, "failed", failure_kind=kind, returncode=result.returncode,
                **({"diagnostic_code": diagnostic} if diagnostic else {}),
            )
            raise SubscriptionInvocationFailed(
                kind,
                f"{adapter.provider_code} CLI exited {result.returncode}"
                + (f" ({diagnostic})" if diagnostic else ""),
                journal=journal.root,
                diagnostic_code=diagnostic,
            )
        try:
            if streaming_input is not None:
                streaming_input.finish()
                if streaming_input.protocol_error:
                    raise SubscriptionInvocationFailed("malformed_output", streaming_input.protocol_error)
            if adapter.provider_code == "google":
                try:
                    payload = antigravity.parse_stream_output(journal.stdout.read_bytes())
                except OSError as error:
                    raise SubscriptionInvocationFailed("harness_failure", f"cannot read retained Antigravity stream: {error}") from error
                validation_error = next(_schema_validator(schema).iter_errors(payload), None)
                if validation_error is not None:
                    raise SubscriptionInvocationFailed("malformed_output", f"structured response failed its Draft 2020-12 contract: {validation_error.message[:500]}")
            elif adapter.provider_code == "xai":
                if native_text:
                    text = grok.parse_native_text(result.stdout,
                        expected_session_id=command[command.index('--session-id') + 1])
                    payload = {'response': text, 'artifacts': []} if output_mode == 'conversation' else {'content': text}
                else:
                    payload = grok.parse_output(result.stdout)
                validation_error = next(_schema_validator(schema).iter_errors(payload), None)
                if validation_error is not None:
                    raise SubscriptionInvocationFailed("malformed_output", f"structured response failed its Draft 2020-12 contract: {validation_error.message[:500]}")
            elif adapter.provider_code == "meta":
                payload = muse.parse_output(result.stdout)
                validation_error = next(_schema_validator(schema).iter_errors(payload), None)
                if validation_error is not None:
                    raise SubscriptionInvocationFailed("malformed_output", f"structured response failed its Draft 2020-12 contract: {validation_error.message[:500]}")
            elif adapter.provider_code == "anthropic":
                required_tools = tuple(effective_policy["tools"]) if effective_policy["execution_profile"] == "research-fresh" else ()
                payload = parse_claude_sdk_response(result.stdout, schema, required_tools=required_tools, expected_model=adapter.model_code)
            else:
                required_tools = tuple(effective_policy["tools"]) if effective_policy["execution_profile"] == "research-fresh" else ()
                if native_text:
                    try:
                        text = codex.parse_native_text(result.stdout, output_path)
                    except ValueError as error:
                        raise SubscriptionInvocationFailed('malformed_output', str(error)) from error
                    payload = {'response': text, 'artifacts': []} if output_mode == 'conversation' else {'content': text}
                    validation_error = next(_schema_validator(schema).iter_errors(payload), None)
                    if validation_error is not None:
                        raise SubscriptionInvocationFailed('harness_failure', 'native text does not match its bound output contract: ' + validation_error.message[:500])
                else:
                    payload = parse_structured_response(adapter, result.stdout, output_path, schema, required_tools=required_tools)
        except (SubscriptionInvocationFailed, antigravity.AntigravityBoundaryError, grok.GrokBoundaryError, muse.MuseBoundaryError) as error:
            if not isinstance(error, SubscriptionInvocationFailed):
                error = SubscriptionInvocationFailed(getattr(error, 'kind', 'malformed_output'), str(error))
            finish_run_journal(
                journal, "failed", failure_kind=error.kind,
                **({"diagnostic_code": error.diagnostic_code} if error.diagnostic_code else {}),
            )
            error.journal = journal.root
            raise error
        finish_run_journal(journal, "success")
        return payload, journal.root
