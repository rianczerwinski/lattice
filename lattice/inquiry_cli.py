"""Launch and operate durable askers through the installed service."""
import json
from pathlib import Path
import uuid

from .client import LatticeClient


def register(subparsers):
    parser = subparsers.add_parser('inquiry', help='service-owned delegated conversations')
    parser.set_defaults(handler=command)
    commands = parser.add_subparsers(dest='inquiry_action', required=True)
    create = commands.add_parser('create')
    create.add_argument('--request', required=True)
    create.add_argument('--json', action='store_true')
    listing = commands.add_parser('list')
    listing.add_argument('--project')
    listing.add_argument('--json', action='store_true')
    for action in ('show', 'pause', 'resume', 'stop'):
        item = commands.add_parser(action)
        item.add_argument('inquiry_id')
        item.add_argument('--json', action='store_true')
        if action != 'show':
            item.add_argument('--idempotency-key')


def command(args):
    client = LatticeClient.from_environment()
    action = args.inquiry_action
    if action == 'create':
        result = client.inquiry_create(json.loads(Path(args.request).read_text()))
    elif action == 'list':
        result = client.inquiry_list(args.project)
    elif action == 'show':
        result = client.inquiry(args.inquiry_id)
    else:
        result = client.inquiry_control(args.inquiry_id, {'action': action,
            'idempotency_key': args.idempotency_key or str(uuid.uuid4())})
    if args.json:
        print(json.dumps(result, ensure_ascii=False, indent=2))
    else:
        items = result['items'] if action == 'list' else [result]
        for item in items:
            print(f"{item['inquiry_id']}  {item['phase']}  respondent={item['respondent_conversation_id']}")
            if item.get('report'):
                print(item['report'])
    return 0
