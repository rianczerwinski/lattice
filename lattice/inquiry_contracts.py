"""The first service-owned inquiry slice uses existing conversations and events."""
from typing import Literal

from pydantic import Field, model_validator

from .contracts import ProviderRoute, StrictModel
from .conversation_contracts import RecoveryContextSelection


class InquiryCreate(StrictModel):
    project_id: str
    owning_task_ref: str = Field(min_length=1)
    assignment: str = Field(min_length=1, max_length=200_000)
    authorization: str = Field(min_length=1, max_length=100_000)
    respondent_conversation_id: str
    operator_conversation_id: str | None = None
    operator_route: ProviderRoute = Field(default_factory=lambda: ProviderRoute(
        provider='openai', harness='codex', model='gpt-6.2-sol', effort='high',
        response_transport='native-text', execution_profile='conversation-operator', tools=['lattice_inquiry']))
    idempotency_key: str = Field(min_length=8, max_length=250)

    @model_validator(mode='after')
    def isolated_operator(self):
        route = self.operator_route
        from .execution import route_adapter, validate_execution_policy
        from .contracts import execution_policy
        if route.execution_profile not in {'compiled-fresh', 'conversation-operator'} or route.workspace:
            raise ValueError('inquiry operators require an isolated action packet or native scoped-tool route')
        if route.execution_profile == 'compiled-fresh' and (route.tools or route.response_transport != 'structured'):
            raise ValueError('packet operators require structured output without ambient tools')
        validate_execution_policy(route_adapter(route.model_dump()), **execution_policy(route.model_dump()))
        return self


class InquiryAction(StrictModel):
    operation: Literal['read', 'observations', 'context', 'diagnostics', 'checkpoint', 'summary', 'send', 'steer', 'continue', 'interrupt', 'wait', 'finish', 'escalate']
    content: str = Field(default='', max_length=200_000)
    rationale: str = Field(min_length=1, max_length=4000)
    after: int = Field(default=0, ge=0)
    limit: int = Field(default=3, ge=1, le=20)
    offset: int = Field(default=0, ge=0)
    characters: int = Field(default=12_000, ge=100, le=24_000)
    effort: str | None = None
    context_selection: RecoveryContextSelection | None = None

    @classmethod
    def response_schema(cls):
        """Codex requires every field, including nullable fields, in Structured Outputs.

        Keep convenient parsing defaults internal; the wire contract is explicit
        at every object. Inline the one recovery type so embedding the payload
        in the provider envelope cannot change the root of its local references.
        """
        schema = cls.model_json_schema()
        recovery = schema.pop('$defs')['RecoveryContextSelection']
        schema['properties']['context_selection']['anyOf'] = [recovery, {'type': 'null'}]

        def explicit(node):
            if isinstance(node, dict):
                node.pop('default', None)
                if node.get('type') == 'object':
                    node['required'] = list(node.get('properties', {}))
                    node['additionalProperties'] = False
                for value in node.values():
                    explicit(value)
            elif isinstance(node, list):
                for value in node:
                    explicit(value)

        explicit(schema)
        return schema


class InquiryControl(StrictModel):
    action: Literal['pause', 'resume', 'stop']
    idempotency_key: str = Field(min_length=8, max_length=250)
    expected_event_cursor: int | None = Field(default=None, ge=1)


class InquiryDirection(StrictModel):
    content: str = Field(min_length=1, max_length=200_000)
    expected_event_cursor: int = Field(ge=1, strict=True)
    idempotency_key: str = Field(min_length=8, max_length=250)

    @model_validator(mode='after')
    def nonblank_content(self):
        if not self.content.strip():
            raise ValueError('Direction must contain an instruction')
        return self
