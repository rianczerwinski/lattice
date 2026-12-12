"""Material candidates through the installed owner-authenticated Octopus client.

The selected registered population is evaluated before delivery is bounded.
Incomplete delivery, missing text/vectors and errors cannot admit work. Valid
historical complete-window observations retain their eligibility and identity.
The descriptor extends conversation retrieval without relabelling source files
or reading products as conversations.
"""

from pathlib import Path
import json
import logging
import re
import shutil
import subprocess
import tempfile

from .canonical import canonical_bytes, sha256_bytes, strict_json_loads
from .cumulative_work_contracts import (
    WORK_CORPUS_DELIVERY_LIMIT, WORK_CORPUS_SEMANTIC_TOP, WORK_MATERIAL_LEXICAL_TIMEOUT_SECONDS, WORK_MATERIAL_QUERY_PROCESS_GRACE_SECONDS,
    WORK_MATERIAL_QUERY_TIMEOUT_SECONDS, WorkMaterialSourceV1,
)


LOGGER = logging.getLogger(__name__)
SPACE = 'space_6f6618d2fd52e1357b1c22fca5dfacce757ffa9377ea756392c4623d8fece111'
RECIPE = 'utf8-cp4000-overlap400-maxcosine/1'
MAX_REPLY = 32 * 1024 * 1024
LEXICAL_MODE = 'lexical-only'
VECTOR_GAP = 'VECTOR_INDEX_PENDING'
RENDITION_GAP = 'MATERIAL_RENDITION_GAP'
TEXT_COVERAGE_VERSION = 2


def resolve_materials_reader(binary=None):
    command = binary or shutil.which('octopus-materials')
    if command is None:
        candidate = Path.home() / '.local/bin/octopus-materials'
        if candidate.is_file():
            command = str(candidate)
    if command is None:
        raise OSError('installed octopus-materials command is unavailable')
    return str(command)


def vector_gap(observation):
    response = observation.get('response')
    return (observation.get('http_status') == 503 and isinstance(response, dict)
            and response.get('contract') == 'MaterialSearchFailure/1' and response.get('code') == VECTOR_GAP)


class OctopusMaterialSearch:
    def __init__(self, base_url, *, timeout=WORK_MATERIAL_QUERY_TIMEOUT_SECONDS, binary=None):
        self.base_url, self.timeout, self.binary = base_url.rstrip('/'), timeout, binary

    @staticmethod
    def request_for(query, top, source):
        body = {'query': {'query': {'op': 'bool', 'should': [
            {'op': 'text', 'query': query},
            {'op': 'semantic', 'query': query, 'level': 'segment', 'top': WORK_CORPUS_SEMANTIC_TOP},
        ], 'minimum_should_match': 1}, 'limit': WORK_CORPUS_DELIVERY_LIMIT, 'after': 0,
            'producer': source.producer, 'kind': source.kind}, 'scopes': source.scopes}
        if source.representation is not None:
            body['query']['representation'] = source.representation.model_dump(mode='json')
        return body

    def __call__(self, query, top, source):
        return self._execute(query, top, source, self.request_for(query, top, source), self.timeout)

    @classmethod
    def lexical_request_for(cls, query, top, source):
        body = cls.request_for(query, top, source)
        body['query']['query'] = body['query']['query']['should'][0]
        return body

    def lexical(self, query, top, source):
        body = self.lexical_request_for(query, top, source)
        timeout = min(self.timeout, WORK_MATERIAL_LEXICAL_TIMEOUT_SECONDS)
        return {**self._execute(query, top, source, body, timeout), 'coverage_mode': LEXICAL_MODE}

    def _execute(self, query, top, source, body, timeout):
        record = {'source': 'octopus-materials', 'descriptor': source.model_dump(mode='json'), 'query': query,
                  'proposal_max_results_per_query': top, 'request': body, 'request_sha256': sha256_bytes(canonical_bytes(body)),
                  'source_ref': self.base_url + '/api/materials/v1/search'}
        try:
            binary = resolve_materials_reader(self.binary)
            # The installed client owns authentication, loopback/redirect
            # refusal and response binding. Never copy its credentials here.
            with tempfile.NamedTemporaryFile('w', suffix='.json', prefix='lattice-material-query-') as request:
                json.dump(body['query'], request)
                request.flush()
                command = [str(binary), '--base-url', self.base_url, '--timeout', str(timeout), 'search', '--request', request.name]
                for scope in source.scopes:
                    command.extend(['--scope', scope])
                with tempfile.TemporaryFile() as output, tempfile.TemporaryFile() as errors:
                    process = subprocess.run(command, stdout=output, stderr=errors,
                                             timeout=timeout + WORK_MATERIAL_QUERY_PROCESS_GRACE_SECONDS, check=False)
                    output.seek(0)
                    raw = output.read(MAX_REPLY + 1)
                    errors.seek(0)
                    failure = errors.read(20000).decode('utf-8', errors='replace')
            if process.returncode:
                try:
                    rejection = strict_json_loads(failure)
                except ValueError:
                    rejection = None
                if (isinstance(rejection, dict) and rejection.get('outcome') == 'failed'
                        and rejection.get('code') == VECTOR_GAP and isinstance(rejection.get('reason'), str)):
                    return {**record, 'http_status': 503, 'response': {
                        'contract': 'MaterialSearchFailure/1', 'code': VECTOR_GAP, 'reason': rejection['reason']}}
                raise ValueError(f'installed material search exited {process.returncode}: {failure}')
            if len(raw) > MAX_REPLY:
                raise ValueError('installed material search exceeded its bounded reply')
            response = strict_json_loads(raw)
            if not isinstance(response, dict):
                raise ValueError('material search returned no typed object')
            return {**record, 'http_status': 200, 'response': response}
        except (OSError, ValueError, subprocess.TimeoutExpired) as error:
            LOGGER.warning('Material cumulative-work search unavailable: %s', error)
            return {**record, 'http_status': None, 'response': {'contract': 'MaterialSearchFailure/1', 'reason': str(error)}}


def candidates(searches, *, max_results):
    """Validate native scope/coverage separately from conversation contracts."""
    return _candidate_pages(searches, max_results=max_results)


def lexical_complete(search, *, max_results):
    return (search.get('coverage_mode') == LEXICAL_MODE
            and _candidate_pages([search], max_results=max_results, verify_lexical=True)[2])


def _candidate_pages(searches, *, max_results, verify_lexical=False):
    by_ref, issues = {}, []
    complete = True
    for search in searches:
        page = search.get('response', {})
        if not isinstance(page, dict):
            page = {}
        lexical = search.get('coverage_mode') == LEXICAL_MODE
        descriptor = search['descriptor']
        rows = page.get('results')
        evaluation = page.get('evaluation', {})
        legs = page.get('legs', [])
        if not isinstance(evaluation, dict):
            evaluation = {}
        if not isinstance(legs, list) or any(not isinstance(leg, dict) for leg in legs):
            legs = []
        text = [leg for leg in legs if leg.get('op') == 'text']
        semantic = [leg for leg in legs if leg.get('op') == 'semantic']
        coverage = evaluation.get('text_coverage', {})
        states = coverage.get('states', {}) if isinstance(coverage, dict) else {}
        coverage_valid = (isinstance(coverage, dict) and coverage.get('recipe') == 'utf8-verbatim/1'
                          and isinstance(states, dict) and not set(states) - {'ready', 'native-rendition-required', 'bounded-rendition-required'}
                          and all(type(count) is int and count >= 0 for count in states.values())
                          and coverage.get('source_text_complete') is all(key == 'ready' or count == 0 for key, count in states.items()))
        legacy = page.get('contract') == 'MaterialQueryPage/1'
        population_complete = (
            page.get('page_complete') is True and evaluation.get('page_complete') is True
            and evaluation.get('scope') == 'admitted-material-window'
            and type(page.get('after')) is int and type(page.get('ceiling')) is int
            and 0 <= page['after'] <= page['ceiling']
        ) if legacy else (
            page.get('contract') == 'MaterialSearchPage/1'
            and evaluation.get('scope') == 'selected-registered-materials'
            and evaluation.get('source_inventory_complete') is False
            and page.get('delivery_complete') is True
            and type(page.get('omitted')) is int and page['omitted'] == 0
            and type(page.get('matched')) is int and page['matched'] == page.get('delivered')
            and isinstance(page.get('request_id'), str) and re.fullmatch(r'msearch_[0-9a-f]{64}', page['request_id']) is not None
        )
        valid = (search.get('http_status') == 200 and population_complete
                 and isinstance(rows, list) and evaluation.get('complete') is True
                 and type(page.get('ceiling')) is int and page['ceiling'] >= 0
                 and all(leg.get('complete') is True for leg in legs)
                 and coverage_valid and len(text) == 1 and text[0].get('textCoverage') == coverage)
        selected = descriptor.get('representation')
        selection_matches = selected is None or (not legacy and evaluation.get('representation') == selected)
        if lexical or selected is not None:
            try:
                request_for = (OctopusMaterialSearch.lexical_request_for if lexical
                               else OctopusMaterialSearch.request_for)
                request = request_for(search['query'], max_results, WorkMaterialSourceV1.model_validate(descriptor))
                request_bytes = canonical_bytes(request)
                bound = (canonical_bytes(search.get('request')) == request_bytes
                         and search.get('request_sha256') == sha256_bytes(request_bytes))
            except (ValueError, TypeError, KeyError):
                bound = False
            selection_matches = selection_matches and bound
        valid = valid and selection_matches
        if lexical:
            valid = valid and not legacy and len(legs) == 1
        else:
            valid = (valid and len(semantic) == 1
                     and semantic[0].get('space_id') == SPACE and semantic[0].get('recipe') == RECIPE
                     and semantic[0].get('top') == WORK_CORPUS_SEMANTIC_TOP
                     and semantic[0].get('textCoverage') == coverage
                     and (legacy or semantic[0].get('selection') == 'max-chunk-cosine-within-selected-library'))
        matching_rows = []
        if isinstance(rows, list):
            valid = valid and page.get('delivered') == len(rows) and len(rows) <= max_results
            counts = [page.get(key) for key in ('examined', 'withheld', 'filtered', 'delivered')]
            valid = valid and all(type(value) is int and value >= 0 for value in counts)
            if all(type(value) is int for value in counts):
                valid = valid and counts[0] == sum(counts[1:])
                if not legacy:
                    valid = valid and coverage_valid and sum(states.values()) == counts[0] - counts[1]
            seen = set()
            for row in rows:
                if (not isinstance(row, dict) or not isinstance(row.get('id'), str) or re.fullmatch(r'mver_[0-9a-f]{64}', row['id']) is None
                        or not isinstance(row.get('sha256'), str) or re.fullmatch(r'[0-9a-f]{64}', row['sha256']) is None
                        or row.get('scope') not in descriptor['scopes']
                        or descriptor.get('producer') is not None and row.get('producer') != descriptor['producer']
                        or descriptor.get('kind') is not None and row.get('kind') != descriptor['kind']
                        or selected is not None and (row.get('producer') != 'material-representations'
                                                     or row.get('kind') != 'representation-output')):
                    valid = False
                    continue
                if row['id'] in seen:
                    valid = False
                seen.add(row['id'])
                matching_rows.append(row)
        if selection_matches and (not lexical or valid):
            for row in matching_rows:
                ref = 'octopus:material:' + row['id']
                item = by_ref.setdefault(ref, {'candidate_ref': ref, 'source': 'octopus-materials',
                                             'candidate_sha256': sha256_bytes(canonical_bytes(row)), 'queries': [], 'result': row})
                if search['query'] not in item['queries']:
                    item['queries'].append(search['query'])
        if valid and not lexical and coverage['source_text_complete'] is not True:
            complete = False
            issues.append({'query': search['query'], 'source': 'octopus-materials', 'code': RENDITION_GAP,
                           'affectsCompleteness': True, 'text_states': states,
                           'reason': 'Some selected registered materials have no searchable text rendition.'})
        if lexical and valid and not verify_lexical:
            complete = False
            issues.append({'query': search['query'], 'source': 'octopus-materials', 'code': 'MATERIAL_LEXICAL_ONLY',
                           'affectsCompleteness': True,
                           'reason': 'Lexical candidates are available. This observation has no semantic coverage.'})
        if not valid:
            complete = False
            issues.append({'query': search['query'], 'source': 'octopus-materials', 'code': 'MATERIAL_COVERAGE_INCOMPLETE',
                           'affectsCompleteness': True, 'reason': 'Need complete declared registered population, lexical and exact-space semantic evaluation, full delivery and scope-correct material references; inspect the retained native response. Media/rendition gaps and source-inventory limits remain declared, never whole-source coverage.',
                           **({'cause': page['reason'][:2000]} if isinstance(page.get('reason'), str) else {})})
    return sorted(by_ref.values(), key=lambda item: item['candidate_ref']), issues, complete
