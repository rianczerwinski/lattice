"""An owner-approved roster and the lieutenant's scoped coordination actions."""
from typing import Literal

from pydantic import Field, model_validator

from .contracts import ProviderRoute, StrictModel
from .inquiry_contracts import InquiryCreate


class InquiryMember(StrictModel):
    key: str = Field(min_length=1, max_length=100, pattern=r'^[a-zA-Z0-9_-]+$')
    respondent_conversation_id: str
    assignment: str = Field(min_length=1, max_length=200_000)
    inquiry_id: str | None = None
    operator_route: ProviderRoute = Field(default_factory=lambda: InquiryCreate.model_fields['operator_route'].default_factory())


class InquiryScheduling(StrictModel):
    # A group has at most 64 members; larger limits add no runnable capacity.
    max_respondents: int = Field(default=4, ge=1, le=64, strict=True)
    max_per_provider: int = Field(default=2, ge=1, le=64, strict=True)


class InquiryChild(StrictModel):
    """An owner-declared conversation the lieutenant may materialize later."""
    key: str = Field(min_length=1, max_length=100, pattern=r'^[a-zA-Z0-9_-]+$')
    title: str = Field(min_length=1, max_length=300)
    assignment: str = Field(min_length=1, max_length=200_000)
    route: ProviderRoute
    operator_route: ProviderRoute = Field(default_factory=lambda: InquiryCreate.model_fields['operator_route'].default_factory())


class InquiryGroupCreate(StrictModel):
    contract_version: Literal['InquiryGroup/1.0'] = 'InquiryGroup/1.0'
    project_id: str
    owning_task_ref: str = Field(min_length=1)
    assignment: str = Field(min_length=1, max_length=200_000)
    authorization: str = Field(min_length=1, max_length=100_000)
    # The caller supplies the chosen contact model; no silent model substitution.
    operator_route: ProviderRoute
    members: list[InquiryMember] = Field(default_factory=list, max_length=64)
    children: list[InquiryChild] = Field(default_factory=list, max_length=64)
    scheduling: InquiryScheduling | None = None
    idempotency_key: str = Field(min_length=8, max_length=250)

    @model_validator(mode='after')
    def scoped_roster(self):
        if self.operator_route.execution_profile != 'conversation-operator':
            raise ValueError('lieutenants require the native scoped-tool operator route')
        for route in [self.operator_route, *(member.operator_route for member in [*self.members, *self.children])]:
            # Reuse the existing authority compiler, not a second route policy.
            InquiryCreate(project_id=self.project_id, owning_task_ref=self.owning_task_ref,
                assignment=self.assignment, authorization=self.authorization,
                respondent_conversation_id='validated-at-admission', operator_route=route,
                idempotency_key='validate-group-operator')
        roster = [*self.members, *self.children]
        if not 1 <= len(roster) <= 64:
            raise ValueError('an inquiry requires one to 64 approved participants')
        if len({m.key for m in roster}) != len(roster):
            raise ValueError('participant keys must be unique')
        if len({m.respondent_conversation_id for m in self.members}) != len(self.members):
            raise ValueError('each respondent belongs to one participant')
        return self


class InquiryGroupAction(StrictModel):
    operation: Literal['member_create', 'member_read', 'member_asker', 'member_delegate', 'member_direct', 'member_pause',
        'member_resume', 'member_stop', 'group_configure', 'group_checkpoint', 'group_wait', 'group_finish', 'group_escalate']
    member: str | None = None
    content: str = Field(default='', max_length=200_000)
    rationale: str = Field(min_length=1, max_length=4000)
    expected_member_cursor: int | None = Field(default=None, ge=1)
    after: int = Field(default=0, ge=0)
    limit: int = Field(default=3, ge=1, le=20)
    offset: int = Field(default=0, ge=0)
    characters: int = Field(default=12_000, ge=100, le=24_000)

    @model_validator(mode='after')
    def target(self):
        if self.operation.startswith('member_') and not self.member:
            raise ValueError('a participant operation requires its approved roster key')
        if self.operation == 'member_direct' and not self.content:
            raise ValueError('direction must contain the actual instruction')
        if self.operation == 'member_create' and self.content:
            raise ValueError('child creation uses the declared assignment; delegate with direction afterwards')
        return self
