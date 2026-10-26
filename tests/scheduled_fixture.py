"""Portable real scheduler inputs for isolated installer tests."""
import json
from pathlib import Path
from ops import install

STORAGE = Path(__file__).parent / 'fixtures/scheduled_storage'

def scheduled_sources(root, home):
    root.mkdir(parents=True, exist_ok=True)
    home.mkdir(parents=True, exist_ok=True)
    config = home / 'operator.json'
    config.write_text(json.dumps(dict(contract_version='BackupOperator/1.0', source=str(root),
        control_root=str(home / 'jobs'), reason='synthetic-scheduled',
        worker_limits={'wall_seconds': 25, 'poll_seconds': 0.05, 'terminate_seconds': 0.1},
        capture_limits={'deadline_seconds': 25, 'min_free_bytes': 0, 'checkpoint_files': 1},
        volume_reservation_required=True, max_age_seconds=3600)))
    return install.ScheduledSources(STORAGE / 'lattice_backup.py', STORAGE / 'storage.py', config)

def prepare_schedule(target, root, home):
    sources = scheduled_sources(root, home)
    install.prepare_scheduled_components(target, sources)
    return sources
