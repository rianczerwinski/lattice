"""Build a verified native runtime candidate without touching live publication.

The ordinary installer owns package assembly and manifest production. This
entry selects only that phase; rehearsal and host publication remain separate.
"""
from __future__ import annotations

import argparse
from pathlib import Path

from ops import install


def build(versions_root: Path) -> Path:
    if not versions_root.is_absolute():
        raise ValueError('candidate versions root must be absolute')
    versions_root = versions_root.resolve()
    source = install.SOURCE_ROOT.resolve()
    if versions_root == source or versions_root.is_relative_to(source) or source.is_relative_to(versions_root):
        raise ValueError('candidate versions root overlaps the source checkout')
    install.bootstrap_source_imports()
    revision = install.verify_source()
    target = install.install_runtime(revision, versions_root=versions_root)
    if install.git_revision(install.SOURCE_ROOT) != revision:
        raise RuntimeError('source revision changed during candidate assembly; candidate is not qualified')
    return target


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--versions-root', type=Path, required=True,
                        help='absolute parent for immutable candidates; no service selector is changed')
    args = parser.parse_args()
    target = build(args.versions_root)
    print(f'Verified runtime candidate: {target}', flush=True)
    print('Not published; qualify migration with ops.installer_rehearsal before host activation.', flush=True)


if __name__ == '__main__':
    main()
