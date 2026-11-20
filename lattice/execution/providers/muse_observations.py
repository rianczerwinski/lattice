"""Exposed Muse MSP facts; unknown envelopes retain their uncertainty."""
from __future__ import annotations


_ENVELOPE_FIELDS = {'schema_version', 'id', 'stream', 'sequence', 'recorded_at',
    'record_type', 'durability', 'causation_id', 'payload_type', 'payload_schema_version', 'payload'}


def normalize(message: dict) -> list[dict]:
    """Decode the observed 1.3 envelope without parsing model-authored JSON.

    These are provider-reported facts, not an acknowledgment of external effects.
    Native timestamps and sequence numbers do not supply Lattice's run clock.
    Unknown fields/versions remain raw evidence; they never fail the response.
    """
    if set(message) != _ENVELOPE_FIELDS:
        return []
    if any(type(message[k]) is not int or message[k] != 1
            for k in ('schema_version', 'payload_schema_version')):
        return []
    if (type(message['sequence']) is not int or message['sequence'] < 1
            or type(message['recorded_at']) is not int):
        return []
    stream, payload = message['stream'], message['payload']
    if (not isinstance(message['id'], str) or not message['id']
            or not isinstance(stream, dict) or set(stream) != {'kind', 'id'}
            or stream['kind'] != 'session' or not isinstance(stream['id'], str) or not stream['id']
            or not isinstance(payload, dict)):
        return []
    command = payload.get('command_id')
    if (not isinstance(command, str) or not command or message['causation_id'] != command
            or payload.get('run_stream') != {'kind': 'run', 'id': command}):
        return []
    kind = message['payload_type']
    if kind == 'run.output.delta':
        if (message['record_type'] != 'status' or message['durability'] != 'ephemeral'
                or set(payload) != {'kind', 'command_id', 'run_stream', 'text'}
                or payload['kind'] != 'run_output_delta' or not isinstance(payload['text'], str)):
            return []
        return [{'kind': 'message', 'role': 'assistant', 'text': payload['text'], 'partial': True}]
    if message['record_type'] != 'event' or message['durability'] != 'durable':
        return []
    if kind == 'run.model.configured':
        if (set(payload) != {'kind', 'command_id', 'run_stream', 'provider_id', 'profile_id',
                'model_id', 'display_label', 'source'} or payload['kind'] != 'run_model_configured'
                or payload['provider_id'] != 'meta'
                or not isinstance(payload['model_id'], str) or not payload['model_id']):
            return []
        return [{'kind': 'model', 'model': payload['model_id'], 'provider': 'meta'}]
    if kind == 'tool.result':
        facts = payload.get('correlation_facts')
        if (set(payload) != {'kind', 'command_id', 'run_stream', 'call_id', 'text', 'correlation_facts'}
                or payload['kind'] != 'tool_result' or not isinstance(payload['call_id'], str)
                or not payload['call_id'] or not isinstance(payload['text'], str)
                or not isinstance(facts, dict) or set(facts) != {'tool_name', 'outcome'}
                or not isinstance(facts['tool_name'], str) or not facts['tool_name']
                or facts['outcome'] != 'success'):
            return []
        return [{'kind': 'tool-result', 'id': payload['call_id'], 'name': facts['tool_name'],
            'result': payload['text'], 'is_error': False}]
    if kind == 'run.terminal.completed':
        if (set(payload) != {'kind', 'command_id', 'run_stream', 'terminal', 'text', 'reason'}
                or payload['kind'] != 'run_terminal' or payload['terminal'] != 'completed'
                or not isinstance(payload['text'], str) or payload['reason'] is not None):
            return []
        return [{'kind': 'terminal', 'success': True}]
    return []
