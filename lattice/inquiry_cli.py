"""Launch and operate durable askers through the installed service."""
import json
from pathlib import Path
import uuid

from .client import LatticeClient


def register(subparsers):
    for name, group in (('inquiry', False), ('inquiry-group', True)):
        parser = subparsers.add_parser(name, help='lieutenant-supervised inquiries' if group else 'service-owned delegated conversations')
        parser.set_defaults(handler=command, inquiry_group=group)
        commands = parser.add_subparsers(dest='inquiry_action', required=True)
        create = commands.add_parser('create')
        create.add_argument('--request', required=True)
        create.add_argument('--json', action='store_true')
        listing = commands.add_parser('list')
        listing.add_argument('--project')
        listing.add_argument('--json', action='store_true')
        for action in ('show', 'pause', 'resume', 'stop'):
            item = commands.add_parser(action)
            item.add_argument('inquiry_id', metavar='GROUP_ID' if group else 'INQUIRY_ID')
            item.add_argument('--json', action='store_true')
            if action != 'show':
                item.add_argument('--idempotency-key')
        if not group:
            direct = commands.add_parser('direct', help='save an instruction for the next compatible asker turn')
            direct.add_argument('inquiry_id', metavar='INQUIRY_ID')
            direct.add_argument('--request', required=True)
            direct.add_argument('--json', action='store_true')


def command(args):
    client = LatticeClient.from_environment()
    action = args.inquiry_action
    group = getattr(args, 'inquiry_group', False)
    prefix = 'inquiry_group' if group else 'inquiry'
    if action == 'create':
        result = getattr(client, prefix + '_create')(json.loads(Path(args.request).read_text()))
    elif action == 'list':
        result = getattr(client, prefix + '_list')(args.project)
    elif action == 'show':
        result = getattr(client, prefix)(args.inquiry_id)
    elif action == 'direct':
        result = client.inquiry_direct(args.inquiry_id, json.loads(Path(args.request).read_text()))
    else:
        result = getattr(client, prefix + '_control')(args.inquiry_id, {'action': action,
            'idempotency_key': args.idempotency_key or str(uuid.uuid4())})
    if args.json:
        print(json.dumps(result, ensure_ascii=False, indent=2))
    elif action == 'direct':
        print(f"Direction saved. Event {result['event_id']}.")
    else:
        items = result['items'] if action == 'list' else [result]
        for item in items:
            if group:
                print(f"{item['group_id']}  {item['state']}  lieutenant={item['operator_conversation_id']}  participants={len(item['members'])}")
            else:
                print(f"{item['inquiry_id']}  {item['phase']}  respondent={item['respondent_conversation_id']}")
            if item.get('report'):
                print(item['report'])
    return 0
