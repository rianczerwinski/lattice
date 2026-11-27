"""Managed CLI entry with a lightweight exact execution-result command."""

import argparse
import json
import sys


def add_result_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--external-project-key", required=True)
    parser.add_argument("--operation-key", required=True)


def command_execution_result(args: argparse.Namespace) -> int:
    from .client import LatticeClient

    client = LatticeClient.from_environment(provision_token=False)
    result = client.result(args.external_project_key, args.operation_key)
    print(json.dumps(result.model_dump(mode="json"), indent=2, sort_keys=True))
    return 0 if result.state.value not in {"failed", "interrupted"} else 1


def main(argv: list[str] | None = None) -> None:
    arguments = list(sys.argv[1:] if argv is None else argv)
    if arguments[:1] != ["result"]:
        from .cli import main as full_cli

        return full_cli(arguments)

    parser = argparse.ArgumentParser(prog="lattice result")
    add_result_arguments(parser)
    args = parser.parse_args(arguments[1:])
    try:
        status = command_execution_result(args)
    except (OSError, RuntimeError, ValueError) as error:
        print(f"lattice: {error}", file=sys.stderr)
        status = 1
    raise SystemExit(status)
