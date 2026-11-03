
PRAGMA foreign_keys=ON;

CREATE TABLE IF NOT EXISTS schema_migrations(
    version INTEGER PRIMARY KEY,
    applied_at TEXT NOT NULL
) STRICT;

CREATE TRIGGER IF NOT EXISTS schema_migrations_no_update BEFORE UPDATE ON schema_migrations
BEGIN SELECT RAISE(ABORT, 'Lattice schema migration history is append-only'); END;
CREATE TRIGGER IF NOT EXISTS schema_migrations_no_delete BEFORE DELETE ON schema_migrations
BEGIN SELECT RAISE(ABORT, 'Lattice schema migration history is append-only'); END;

CREATE TABLE IF NOT EXISTS events(
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL UNIQUE,
    project_id TEXT,
    event_type TEXT NOT NULL,
    subject_type TEXT NOT NULL,
    subject_id TEXT NOT NULL,
    payload_json TEXT NOT NULL CHECK(json_valid(payload_json)),
    payload_sha256 TEXT NOT NULL CHECK(length(payload_sha256)=64),
    occurred_at TEXT NOT NULL
) STRICT;

CREATE TRIGGER IF NOT EXISTS events_no_update BEFORE UPDATE ON events
BEGIN SELECT RAISE(ABORT, 'Lattice events are append-only'); END;
CREATE TRIGGER IF NOT EXISTS events_no_delete BEFORE DELETE ON events
BEGIN SELECT RAISE(ABORT, 'Lattice events are append-only'); END;

CREATE TABLE IF NOT EXISTS ledger_changes(
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    change_id TEXT NOT NULL UNIQUE,
    table_name TEXT NOT NULL,
    operation TEXT NOT NULL CHECK(operation IN ('baseline','insert','update','delete')),
    primary_key_json TEXT NOT NULL CHECK(json_valid(primary_key_json)),
    row_json TEXT CHECK(row_json IS NULL OR json_valid(row_json)),
    occurred_at TEXT NOT NULL
) STRICT;

CREATE TRIGGER IF NOT EXISTS ledger_changes_no_update BEFORE UPDATE ON ledger_changes
BEGIN SELECT RAISE(ABORT, 'Lattice change ledger is append-only'); END;
CREATE TRIGGER IF NOT EXISTS ledger_changes_no_delete BEFORE DELETE ON ledger_changes
BEGIN SELECT RAISE(ABORT, 'Lattice change ledger is append-only'); END;

CREATE TABLE IF NOT EXISTS append_integrity(
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    stream TEXT NOT NULL CHECK(stream IN ('event','ledger-change')),
    source_seq INTEGER NOT NULL,
    prev_sha256 TEXT NOT NULL CHECK(length(prev_sha256)=64),
    entry_sha256 TEXT NOT NULL CHECK(length(entry_sha256)=64),
    created_at TEXT NOT NULL,
    UNIQUE(stream, source_seq)
) STRICT;

CREATE TRIGGER IF NOT EXISTS append_integrity_no_update BEFORE UPDATE ON append_integrity
BEGIN SELECT RAISE(ABORT, 'Lattice integrity chain is append-only'); END;
CREATE TRIGGER IF NOT EXISTS append_integrity_no_delete BEFORE DELETE ON append_integrity
BEGIN SELECT RAISE(ABORT, 'Lattice integrity chain is append-only'); END;

CREATE TRIGGER IF NOT EXISTS events_append_integrity AFTER INSERT ON events WHEN lattice_replaying()=0
BEGIN
    INSERT INTO append_integrity(stream,source_seq,prev_sha256,entry_sha256,created_at)
    VALUES(
        'event',
        NEW.seq,
        COALESCE((SELECT entry_sha256 FROM append_integrity ORDER BY seq DESC LIMIT 1),'0000000000000000000000000000000000000000000000000000000000000000'),
        lattice_integrity_hash('event',COALESCE((SELECT entry_sha256 FROM append_integrity ORDER BY seq DESC LIMIT 1),'0000000000000000000000000000000000000000000000000000000000000000'),NEW.seq,NEW.event_id,NEW.project_id,NEW.event_type,NEW.subject_type,NEW.subject_id,NEW.payload_json,NEW.payload_sha256,NEW.occurred_at),
        lattice_stamp()
    );
END;

CREATE TRIGGER IF NOT EXISTS ledger_changes_append_integrity AFTER INSERT ON ledger_changes WHEN lattice_replaying()=0
BEGIN
    INSERT INTO append_integrity(stream,source_seq,prev_sha256,entry_sha256,created_at)
    VALUES(
        'ledger-change',
        NEW.seq,
        COALESCE((SELECT entry_sha256 FROM append_integrity ORDER BY seq DESC LIMIT 1),'0000000000000000000000000000000000000000000000000000000000000000'),
        lattice_integrity_hash('ledger-change',COALESCE((SELECT entry_sha256 FROM append_integrity ORDER BY seq DESC LIMIT 1),'0000000000000000000000000000000000000000000000000000000000000000'),NEW.seq,NEW.change_id,NEW.table_name,NEW.operation,NEW.primary_key_json,NEW.row_json,NEW.occurred_at),
        lattice_stamp()
    );
END;

CREATE TABLE IF NOT EXISTS projects(
    project_id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    purpose TEXT NOT NULL,
    workflow_pack TEXT,
    created_at TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS roles(
    role_id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(project_id),
    name TEXT NOT NULL,
    instructions_block_id TEXT NOT NULL,
    incentives_json TEXT NOT NULL CHECK(json_valid(incentives_json)),
    authority_limits_json TEXT NOT NULL CHECK(json_valid(authority_limits_json)),
    workflow_role_key TEXT,
    route_policy_json TEXT NOT NULL DEFAULT '{"kind":"operator-selectable"}' CHECK(json_valid(route_policy_json)),
    created_at TEXT NOT NULL,
    UNIQUE(project_id, name)
) STRICT;

CREATE TABLE IF NOT EXISTS role_sessions(
    role_session_id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(project_id),
    role_id TEXT NOT NULL REFERENCES roles(role_id),
    label TEXT NOT NULL,
    route_revision INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS context_blocks(
    block_id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(project_id),
    semantic_type TEXT NOT NULL,
    content_sha256 TEXT NOT NULL CHECK(length(content_sha256)=64),
    byte_count INTEGER NOT NULL CHECK(byte_count>=0),
    initial_status TEXT NOT NULL,
    producing_invocation_id TEXT,
    source_ref TEXT,
    source_sha256 TEXT,
    authority TEXT NOT NULL,
    evidence_level TEXT NOT NULL,
    sensitivity TEXT NOT NULL,
    transformation_json TEXT CHECK(transformation_json IS NULL OR json_valid(transformation_json)),
    created_at TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS block_status(
    block_id TEXT PRIMARY KEY REFERENCES context_blocks(block_id),
    status TEXT NOT NULL,
    revision INTEGER NOT NULL,
    event_id TEXT NOT NULL REFERENCES events(event_id)
) STRICT;

CREATE TABLE IF NOT EXISTS drafts(
    draft_id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(project_id),
    role_session_id TEXT NOT NULL REFERENCES role_sessions(role_session_id),
    prompt_block_id TEXT NOT NULL REFERENCES context_blocks(block_id),
    route_json TEXT NOT NULL CHECK(json_valid(route_json)),
    selections_json TEXT NOT NULL CHECK(json_valid(selections_json)),
    parents_json TEXT NOT NULL CHECK(json_valid(parents_json)),
    relation TEXT NOT NULL,
    context_mode TEXT NOT NULL DEFAULT 'standard',
    response_schema_json TEXT NOT NULL CHECK(json_valid(response_schema_json)),
    revision INTEGER NOT NULL DEFAULT 1,
    state TEXT NOT NULL,
    invocation_id TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS invocations(
    invocation_id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(project_id),
    role_session_id TEXT NOT NULL REFERENCES role_sessions(role_session_id),
    draft_id TEXT REFERENCES drafts(draft_id),
    manifest_artifact_id TEXT NOT NULL UNIQUE,
    manifest_sha256 TEXT NOT NULL CHECK(length(manifest_sha256)=64),
    manifest_json TEXT NOT NULL CHECK(json_valid(manifest_json)),
    compiled_prompt_sha256 TEXT NOT NULL CHECK(length(compiled_prompt_sha256)=64),
    route_json TEXT NOT NULL CHECK(json_valid(route_json)),
    response_schema_json TEXT NOT NULL CHECK(json_valid(response_schema_json)),
    state TEXT NOT NULL,
    output_block_id TEXT REFERENCES context_blocks(block_id),
    terminal_kind TEXT,
    created_at TEXT NOT NULL,
    completed_at TEXT
) STRICT;

CREATE TABLE IF NOT EXISTS edges(
    edge_id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(project_id),
    relation TEXT NOT NULL,
    source_type TEXT NOT NULL,
    source_id TEXT NOT NULL,
    source_revision TEXT NOT NULL,
    target_type TEXT NOT NULL,
    target_id TEXT NOT NULL,
    target_revision TEXT NOT NULL,
    metadata_json TEXT NOT NULL CHECK(json_valid(metadata_json)),
    created_at TEXT NOT NULL,
    UNIQUE(relation, source_type, source_id, source_revision, target_type, target_id, target_revision)
) STRICT;

CREATE TABLE IF NOT EXISTS attempts(
    attempt_id TEXT PRIMARY KEY,
    invocation_id TEXT NOT NULL REFERENCES invocations(invocation_id),
    attempt_number INTEGER NOT NULL CHECK(attempt_number>0),
    idempotency_key TEXT NOT NULL UNIQUE,
    state TEXT NOT NULL,
    owner_boot_id TEXT,
    lease_id TEXT,
    journal_path TEXT,
    output_sha256 TEXT,
    failure_kind TEXT,
    error_text TEXT,
    runtime_receipt_json TEXT CHECK(runtime_receipt_json IS NULL OR json_valid(runtime_receipt_json)),
    started_at TEXT NOT NULL,
    heartbeat_at TEXT,
    completed_at TEXT,
    UNIQUE(invocation_id, attempt_number)
) STRICT;

CREATE TABLE IF NOT EXISTS leases(
    lease_id TEXT PRIMARY KEY,
    invocation_id TEXT NOT NULL REFERENCES invocations(invocation_id),
    attempt_id TEXT NOT NULL UNIQUE REFERENCES attempts(attempt_id),
    owner_boot_id TEXT NOT NULL,
    state TEXT NOT NULL,
    acquired_at TEXT NOT NULL,
    expires_at INTEGER NOT NULL,
    released_at TEXT
) STRICT;

CREATE UNIQUE INDEX IF NOT EXISTS one_active_invocation_lease
ON leases(invocation_id) WHERE state='active';

CREATE TABLE IF NOT EXISTS slices(
    slice_id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(project_id),
    scope TEXT NOT NULL DEFAULT 'project' CHECK(scope IN ('project','global')),
    name TEXT NOT NULL,
    query_json TEXT NOT NULL CHECK(json_valid(query_json)),
    external_ref TEXT UNIQUE,
    revision INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS artifacts(
    artifact_id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(project_id),
    artifact_kind TEXT NOT NULL,
    generated_json TEXT NOT NULL CHECK(json_valid(generated_json)),
    content_sha256 TEXT NOT NULL,
    created_at TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS workflow_commands(
    command_id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(project_id),
    pack_id TEXT NOT NULL,
    operation TEXT NOT NULL,
    arguments_json TEXT NOT NULL CHECK(json_valid(arguments_json)),
    idempotency_key TEXT NOT NULL UNIQUE,
    expected_workflow_revision INTEGER,
    pack_canonical_sha256 TEXT,
    review_sha256 TEXT,
    review_json TEXT CHECK(review_json IS NULL OR json_valid(review_json)),
    state TEXT NOT NULL,
    owner_boot_id TEXT NOT NULL,
    result_sha256 TEXT,
    receipt_json TEXT CHECK(receipt_json IS NULL OR json_valid(receipt_json)),
    error_text TEXT,
    started_at TEXT NOT NULL,
    completed_at TEXT
) STRICT;

CREATE TABLE IF NOT EXISTS conversation_imports(
    import_id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(project_id),
    conversation_id TEXT NOT NULL,
    provider TEXT NOT NULL,
    transcript_sha256 TEXT NOT NULL CHECK(length(transcript_sha256)=64),
    refs_sha256 TEXT NOT NULL CHECK(length(refs_sha256)=64),
    state TEXT NOT NULL,
    owner_boot_id TEXT NOT NULL,
    result_sha256 TEXT,
    role_session_id TEXT REFERENCES role_sessions(role_session_id),
    proof_limit_block_id TEXT REFERENCES context_blocks(block_id),
    error_text TEXT,
    started_at TEXT NOT NULL,
    completed_at TEXT,
    UNIQUE(project_id,conversation_id,provider,transcript_sha256,refs_sha256)
) STRICT;

CREATE TABLE IF NOT EXISTS conversation_import_turns(
    import_id TEXT NOT NULL REFERENCES conversation_imports(import_id),
    ordinal INTEGER NOT NULL CHECK(ordinal>=0),
    prompt_sha256 TEXT NOT NULL CHECK(length(prompt_sha256)=64),
    response_sha256 TEXT NOT NULL CHECK(length(response_sha256)=64),
    response_state TEXT NOT NULL DEFAULT 'present' CHECK(response_state IN ('present','absent')),
    draft_id TEXT REFERENCES drafts(draft_id),
    invocation_id TEXT REFERENCES invocations(invocation_id),
    output_block_id TEXT REFERENCES context_blocks(block_id),
    state TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY(import_id, ordinal)
) STRICT;

CREATE UNIQUE INDEX IF NOT EXISTS one_running_workflow_command
ON workflow_commands(project_id) WHERE state='running';

CREATE TABLE IF NOT EXISTS workflow_instances(
    project_id TEXT PRIMARY KEY REFERENCES projects(project_id),
    pack_id TEXT NOT NULL,
    state TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK(revision>0),
    automatic_grants_json TEXT NOT NULL CHECK(json_valid(automatic_grants_json)),
    selector_json TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(selector_json)),
    pack_canonical_sha256 TEXT,
    pack_definition_sha256 TEXT,
    current_blackboard_block_id TEXT REFERENCES context_blocks(block_id),
    state_entry_seq INTEGER NOT NULL DEFAULT 0 CHECK(state_entry_seq>=0),
    updated_at TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS workflow_transitions(
    transition_id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(project_id),
    pack_id TEXT NOT NULL,
    from_state TEXT NOT NULL,
    to_state TEXT NOT NULL,
    revision INTEGER NOT NULL,
    evidence_block_ids_json TEXT NOT NULL CHECK(json_valid(evidence_block_ids_json)),
    payload_sha256 TEXT NOT NULL,
    pack_canonical_sha256 TEXT,
    created_at TEXT NOT NULL,
    UNIQUE(project_id, revision)
) STRICT;

CREATE TABLE IF NOT EXISTS workflow_triggers(
    trigger_id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(project_id),
    trigger_name TEXT NOT NULL,
    required_action TEXT NOT NULL,
    state TEXT NOT NULL,
    source_transition_id TEXT NOT NULL REFERENCES workflow_transitions(transition_id),
    pack_canonical_sha256 TEXT,
    action_sha256 TEXT,
    action_json TEXT CHECK(action_json IS NULL OR json_valid(action_json)),
    result_ref TEXT,
    error_text TEXT,
    created_at TEXT NOT NULL,
    completed_at TEXT
) STRICT;

CREATE TABLE IF NOT EXISTS role_context_defaults(
    role_id TEXT NOT NULL REFERENCES roles(role_id),
    block_id TEXT NOT NULL REFERENCES context_blocks(block_id),
    module_id TEXT NOT NULL,
    mode TEXT NOT NULL,
    active INTEGER NOT NULL CHECK(active IN (0,1)),
    PRIMARY KEY(role_id, block_id)
) STRICT;

CREATE INDEX IF NOT EXISTS events_project_seq ON events(project_id, seq);
CREATE INDEX IF NOT EXISTS events_subject_seq ON events(subject_type, subject_id, event_type, seq);
CREATE INDEX IF NOT EXISTS invocations_project_created ON invocations(project_id, created_at);
CREATE INDEX IF NOT EXISTS edges_source ON edges(source_type, source_id);
CREATE INDEX IF NOT EXISTS edges_target ON edges(target_type, target_id);
CREATE INDEX IF NOT EXISTS ledger_changes_current ON ledger_changes(table_name, primary_key_json, seq DESC);
