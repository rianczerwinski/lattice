"""Pick an exact listed model from each recognized subscription model family."""

import re


_MODEL_IDS = {
    'anthropic': re.compile(r'claude-(?P<family>opus|sonnet|haiku|fable)-(?P<major>\d+)(?:-(?P<minor>[0-9]{1,2}))?'),
    'openai': re.compile(r'gpt-(?P<major>\d+)(?:\.(?P<minor>\d+))?-(?P<family>sol|astra|terra|luna)'),
    'google': re.compile(r'gemini-(?P<major>\d+)(?:\.(?P<minor>\d+))?-(?P<family>hydrogen|argon|flash|pro)-(?P<variant>high|xhigh|medium|low)'),
    'xai': re.compile(r'(?P<family>grok)-(?P<major>\d+)\.(?P<minor>\d+)'),
    'meta': re.compile(r'muse-(?P<family>spark)-(?P<major>\d+)\.(?P<minor>\d+)(?:-(?P<variant>contributor))?'),
}

# Within a generation, a family pick keeps the ordinary reasoning variant.
# Other variants and dated snapshots remain available as explicit model IDs.
_VARIANTS = {None: 4, 'high': 4, 'xhigh': 3, 'medium': 2, 'low': 1, 'contributor': 1}


def listed_family_models(provider: str, model_ids: list[str]) -> dict[str, str]:
    pattern = _MODEL_IDS.get(provider)
    if pattern is None:
        return {}
    families = {}
    for model in model_ids:
        match = pattern.fullmatch(model)
        if match is None:
            continue
        fields = match.groupdict()
        rank = (int(fields['major']), int(fields['minor'] or 0), _VARIANTS[fields.get('variant')], model)
        family = fields['family']
        if family not in families or rank > families[family]:
            families[family] = rank
    return {family: families[family][-1] for family in sorted(families)}
