"""Independent scope, candidate identity and interrupted-search checkpoints."""

from copy import deepcopy
import fcntl
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import time
from types import SimpleNamespace

import pytest

from lattice.canonical import canonical_bytes, sha256_bytes
from lattice.cumulative_work import CumulativeWorkRegistry
from lattice.cumulative_work_contracts import WorkCorpusPolicyV1, WorkFinishV1, WorkMaterialSourceV1, WorkProposalV1, WorkRelation, cumulative_work_id
from lattice import material_corpus
from lattice.store import LatticeConflict
from lattice.recovery_references import referenced_blob_digests
from test_cumulative_work import proposal, successful_search as success_search, reserve_request
from test_cumulative_work import failed_search


SOURCE = WorkMaterialSourceV1(source='octopus-materials', scopes=['canon'])


def page():
    coverage = {'recipe': 'utf8-verbatim/1', 'states': {'ready': 1}, 'source_text_complete': True, 'scope': 'registered text only'}
    return {'contract': 'MaterialQueryPage/1', 'results': [{'id': 'mver_' + 'a' * 64, 'sha256': 'b' * 64, 'scope': 'canon',
            'producer': 'canon-native', 'kind': 'canon-reading-output', 'title': 'Retained reading'}],
            'ceiling': 1, 'after': 1, 'page_complete': True, 'examined': 1, 'delivered': 1, 'withheld': 0, 'filtered': 0,
            'evaluation': {'complete': True, 'page_complete': True, 'scope': 'admitted-material-window',
                           'source_inventory_complete': False, 'text_coverage': coverage},
            'legs': [{'op': 'text', 'complete': True, 'textCoverage': coverage},
                     {'op': 'semantic', 'complete': True, 'space_id': material_corpus.SPACE,
                      'recipe': material_corpus.RECIPE, 'top': 200, 'textCoverage': coverage}]}


def material_search(query, top, source):
    request = material_corpus.OctopusMaterialSearch.request_for(query, top, source)
    return {'source': 'octopus-materials', 'descriptor': source.model_dump(mode='json'), 'query': query,
            'request': request, 'request_sha256': sha256_bytes(canonical_bytes(request)), 'http_status': 200, 'response': page()}


def material_proposal(key, *, union=False):
    value = proposal(key).model_dump(mode='json')
    value['corpus']['sources'] = (['octopus'] if union else []) + [SOURCE.model_dump(mode='json')]
    return WorkProposalV1.model_validate(value)


def test_followup_rechecks_material_scope_even_for_the_same_material_query(lattice_env):
    searches = []

    def search(query, top, source):
        searches.append((query, source.scopes))
        return material_search(query, top, source)

    search.request_for = material_corpus.OctopusMaterialSearch.request_for
    registry = CumulativeWorkRegistry(lattice_env['store'], material_search=search)
    original = registry.propose(material_proposal('material-donor-scope'))
    request = material_proposal('material-followup-scope').model_dump(mode='json')
    request['reuse_coverage'] = {
        'work_id': original['work_id'], 'coverage_sha256': original['coverage']['sha256'],
    }
    searches.clear()
    followup = registry.propose(WorkProposalV1.model_validate(request))
    assert searches == [(request['search_queries'][0], ['canon'])]
    assert followup['coverage_receipt']['complete'] is True
    assert 'borrowed_from' not in followup['coverage_receipt']


def test_old_policy_serialization_is_unchanged_and_material_scopes_are_explicit():
    assert WorkCorpusPolicyV1().model_dump(mode='json') == {
        'sources': ['octopus'], 'required': True, 'max_results_per_query': 200, 'max_coverage_age_seconds': 3600}
    with pytest.raises(ValueError):
        WorkMaterialSourceV1(source='octopus-materials', scopes=[])
    with pytest.raises(ValueError):
        WorkCorpusPolicyV1(sources=[SOURCE, SOURCE])


@pytest.mark.parametrize("fault", [None, "missing selector", "substituted selector", "changed request", "foreign wrapper"])
def test_registered_representation_coverage_is_bound_to_the_named_family(lattice_env, fault):
    selection = {"producer": "field-populator", "kind": "retained-field-verification-record"}
    value = material_proposal("representation-" + str(fault)).model_dump(mode="json")
    value["corpus"]["sources"] = [{"source": "octopus-materials", "scopes": ["private"],
                                   "representation": selection}]
    requested = WorkProposalV1.model_validate(value)
    assert SOURCE.model_dump(mode="json") == {
        "source": "octopus-materials", "scopes": ["canon"], "producer": None, "kind": None,
    }
    with pytest.raises(ValueError, match="choose a representation"):
        WorkMaterialSourceV1.model_validate(value["corpus"]["sources"][0] | {"producer": "field-populator"})

    def search(query, top, source):
        observation = material_search(query, top, source)
        wire = observation["request"]["query"]
        assert wire["representation"] == selection and wire["producer"] is None
        response = observation["response"]
        response.update(contract="MaterialSearchPage/1", delivery_complete=True, matched=1, omitted=0,
                        request_id="msearch_" + "c"*64)
        response["evaluation"].update(scope="selected-registered-materials", representation=dict(selection))
        response["legs"][1]["selection"] = "max-chunk-cosine-within-selected-library"
        response["results"][0].update(scope="private", producer="material-representations", kind="representation-output")
        if fault == "missing selector":
            del response["evaluation"]["representation"]
        elif fault == "substituted selector":
            response["evaluation"]["representation"]["producer"] = "other-producer"
        elif fault == "changed request":
            wire["representation"]["kind"] = "other-kind"
            observation["request_sha256"] = sha256_bytes(canonical_bytes(observation["request"]))
        elif fault == "foreign wrapper":
            response["results"][0]["producer"] = "field-populator"
        return observation

    registry = CumulativeWorkRegistry(lattice_env["store"], lambda *args: pytest.fail("material-only request"), search)
    item = registry.propose(requested)
    receipt = item["coverage_receipt"]
    if fault is None:
        assert receipt["complete"] is True
        assert len(receipt["candidates"]) == 1
        assert registry.reserve(item["work_id"], reserve_request(item))["state"] == "active"
    else:
        assert receipt["complete"] is False
        assert receipt["candidates"] == []
        with pytest.raises(LatticeConflict, match="coverage is incomplete"):
            registry.reserve(item["work_id"], reserve_request(item))


def test_new_operator_can_discover_loaded_source_support(lattice_env):
    status = CumulativeWorkRegistry(lattice_env['store']).status()
    assert status['supported_corpus_sources'] == ['octopus', 'octopus-materials']
    assert 'per proposal' in status['material_source_qualification']
    assert status['material_source_selectors'] == ['resource', 'representation']
    assert status['material_partial_discovery'] == {'mode': 'lexical-only', 'trigger': 'VECTOR_INDEX_PENDING'}


def test_union_keeps_material_and_conversation_identities_separate(lattice_env):
    registry = CumulativeWorkRegistry(lattice_env['store'], success_search([{'id': 'conversation-a', 'title': 'Prior inquiry'}]), material_search)
    item = registry.propose(material_proposal('material-union', union=True))
    receipt = item['coverage_receipt']
    assert receipt['complete'] is True
    refs = {candidate['candidate_ref'] for candidate in receipt['candidates']}
    assert refs == {'octopus:conversation:conversation-a', 'octopus:material:mver_' + 'a' * 64}
    assert registry.reserve(item['work_id'], reserve_request(item))['state'] == 'active'
    with lattice_env['store']._connect() as connection:
        targets = {tuple(row) for row in connection.execute(
            "SELECT target_type,target_id FROM edges WHERE source_type='cumulative-work' AND source_id=? AND relation='distinct_from'",
            (item['work_id'],))}
    assert targets == {('octopus-conversation', 'octopus:conversation:conversation-a'),
                       ('octopus-material', 'octopus:material:mver_' + 'a' * 64)}


def test_material_evidence_lookup_checks_completed_citations_through_operator_routes(lattice_env, monkeypatch, capsys):
    from fastapi.testclient import TestClient

    from lattice.cli import main
    from lattice.client import LatticeClient
    from lattice.security import ensure_cli_token
    from lattice.server import create_app

    store = lattice_env['store']
    registry = CumulativeWorkRegistry(store, success_search(), material_search)
    version = 'mver_' + 'a' * 64
    other_version = 'mver_' + 'c' * 64
    ref = f'octopus:material:{version}'

    def finish(key, refs, kind, *, outcome='completed'):
        request = material_proposal(key).model_copy(update={'title': key, 'objective': f'Check independent evidence: {key}'})
        item = registry.propose(request)
        assert ref in {candidate['candidate_ref'] for candidate in item['coverage_receipt']['candidates']}
        item = registry.reserve(item['work_id'], reserve_request(item))
        return registry.finish(item['work_id'], WorkFinishV1(
            expected_revision=item['revision'], lease_id=item['lease']['lease_id'], outcome=outcome,
            result_kind=kind, summary='Retained test evidence', content='Retained result text', evidence_refs=refs,
        ))

    original = finish('original citation', [ref], 'negative-result')
    finish('coverage only', [f'octopus:material:{other_version}'], 'result')
    finish('failed work', [ref], 'failure', outcome='failed')
    reuse = registry.propose(material_proposal('uses original by utility').model_copy(
        update={'objective': 'Check independent evidence: original citation'},
    ))
    target = f"work:{original['work_id']}"
    reuse = registry.reserve(reuse['work_id'], reserve_request(reuse, relations={target: WorkRelation.satisfies}))
    assert reuse['reservation_outcome'] == 'reused'
    token = ensure_cli_token(lattice_env['config'].operator_token)
    host = '127.0.0.1:9010'
    headers = {'Authorization': f'Bearer {token}'}
    path = '/api/v1/work/evidence'

    with TestClient(create_app(lattice_env['config']), base_url=f'http://{host}') as http:
        assert http.get(path, params={'version_id': version}).status_code in (401, 403)
        assert http.get('/api/v1/work/status', headers=headers).json()['material_result_evidence'] is True
        first = http.get(path, headers=headers, params={'version_id': version, 'limit': 1}).json()
        assert first['examined'] == 1 and first['items'] == [] and first['next_after']
        cursor = first['next_after']
        assert http.get(path, headers=headers, params={'version_id': other_version, 'after': cursor}).status_code == 422
        assert http.get(path, headers=headers, params={'version_id': version, 'limit': 17}).status_code == 422

        latest = finish('arrives between pages', [ref], 'result')
        before = registry.list()
        second = http.get(path, headers=headers, params={'version_id': version, 'limit': 1, 'after': cursor}).json()
        assert second['examined'] == 1 and second['next_after'] is None
        hit, = second['items']
        assert hit['work_id'] == original['work_id'] and hit['result_kind'] == 'negative-result'
        assert hit['result_source']['block_id'] == original['result_block_id']
        assert hit['evidence'] == {'ref': ref, 'version_id': version, 'binding': 'retained-coverage',
                                   'scope': 'canon', 'sha256': 'b' * 64}

        def existing_client(*, provision_token):
            assert provision_token is False
            return LatticeClient(f'http://{host}', token, host)

        def request(_self, method, path):
            assert method == 'GET' and path.startswith('/api/v1/work/evidence?')
            response = http.get(path, headers=headers)
            assert response.status_code == 200, response.text
            return response.json()

        monkeypatch.setattr(LatticeClient, 'from_environment', staticmethod(existing_client))
        monkeypatch.setattr(LatticeClient, '_request', request)
        with pytest.raises(SystemExit) as exit_code:
            main(['work', 'evidence', version, '--json'])
        assert exit_code.value.code == 0
        page = json.loads(capsys.readouterr().out)
        assert [row['work_id'] for row in page['items']] == [latest['work_id'], original['work_id']]
        assert page['examined'] == 3 and page['next_after'] is None
        assert registry.list() == before

        unbound = http.get(path, headers=headers, params={'version_id': other_version}).json()['items']
        assert len(unbound) == 1 and unbound[0]['evidence']['binding'] == 'not-in-original-coverage'
        absent = http.get(path, headers=headers, params={'version_id': 'mver_' + 'f' * 64}).json()
        assert absent['examined'] == 3 and absent['items'] == [] and absent['next_after'] is None
        blob = store.blobs.path_for(hit['result_source']['sha256'])
        blob.write_bytes(blob.read_bytes() + b' ')
        damaged = http.get(path, headers=headers, params={'version_id': version, 'after': cursor})
        assert damaged.status_code == 409 and original['work_id'] in damaged.json()['detail']


@pytest.mark.parametrize('fault', ['page', 'evaluation', 'semantic', 'space', 'scope', 'digest', 'counts', 'coverage', 'cap', 'malformed'])
def test_false_material_success_blocks_reservation_without_leaking_foreign_scope(lattice_env, fault):
    def search(query, top, source):
        result = material_search(query, top, source)
        value = result['response']
        if fault == 'page': value['page_complete'] = False
        if fault == 'evaluation': value['evaluation']['complete'] = False
        if fault == 'semantic': value['legs'].pop()
        if fault == 'space': value['legs'][1]['space_id'] = 'wrong-native-space'
        if fault == 'scope': value['results'][0]['scope'] = 'private-unrequested'
        if fault == 'digest': value['results'][0]['sha256'] = 'false-digest'
        if fault == 'counts': value['examined'] = 2
        if fault == 'coverage': value['evaluation']['text_coverage'] = {}
        if fault == 'cap': value['results'] *= 201
        if fault == 'malformed': result['response'] = []
        return result
    registry = CumulativeWorkRegistry(lattice_env['store'], lambda *args: pytest.fail('material-only request must not search conversations'), search)
    item = registry.propose(material_proposal('false-' + fault))
    assert item['coverage_receipt']['complete'] is False
    if fault == 'scope':
        assert item['coverage_receipt']['candidates'] == []
    with pytest.raises(LatticeConflict, match='coverage is incomplete'):
        registry.reserve(item['work_id'], reserve_request(item))


def test_installed_material_client_owns_authentication_and_exact_query(monkeypatch):
    def run(command, *, stdout, stderr, timeout, check):
        assert command[0] == '/fixture/installed-octopus-materials'
        assert '--base-url' in command and '--scope' in command and command[-1] == 'canon'
        assert '--capability' not in command
        assert command[command.index('--request') - 1] == 'search'
        assert float(command[command.index('--timeout') + 1]) == 225.0
        assert timeout == 230.0
        body = json.loads(Path(command[command.index('--request') + 1]).read_text())
        assert [clause['op'] for clause in body['query']['should']] == ['text', 'semantic']
        assert body['query']['should'][1]['top'] == 200 and body['limit'] == 1000 and body['after'] == 0
        stdout.write(canonical_bytes(page()))
        return SimpleNamespace(returncode=0)
    monkeypatch.setattr(material_corpus.subprocess, 'run', run)
    search = material_corpus.OctopusMaterialSearch('http://127.0.0.1:8000', binary='/fixture/installed-octopus-materials')
    result = search('earlier reading', 200, SOURCE)
    assert material_corpus.candidates([result], max_results=200)[2] is True
    assert result['source_ref'].endswith('/api/materials/v1/search')


def library_page():
    value = page()
    value.update(contract='MaterialSearchPage/1', examined=2501, filtered=2500,
                 request_id='msearch_' + 'c' * 64, matched=1, omitted=0, delivery_complete=True, ceiling=3000)
    value.pop('after')
    value.pop('page_complete')
    value['evaluation'].pop('page_complete')
    value['evaluation']['scope'] = 'selected-registered-materials'
    value['evaluation']['text_coverage']['states'] = {'ready': 2501}
    value['legs'][1]['selection'] = 'max-chunk-cosine-within-selected-library'
    return value


def rendition_page(case):
    value = library_page()
    states = {'all': {'native-rendition-required': 2}, 'mixed': {'ready': 1, 'bounded-rendition-required': 1},
              'empty': {}, 'ready': {'ready': 1}}[case]
    coverage = value['evaluation']['text_coverage']
    coverage.update(states=states, source_text_complete=case in {'empty', 'ready'})
    value['examined'] = sum(states.values())
    if case in {'all', 'empty'}:
        value.update(results=[], matched=0, delivered=0)
    value['filtered'] = value['examined'] - value['delivered']
    for leg in value['legs']:
        leg['matches'] = value['matched']
    value['legs'][1]['unique_chunks'] = states.get('ready', 0)
    return value


@pytest.mark.parametrize('case', ['all', 'mixed', 'empty', 'ready'])
def test_rendition_gap_is_distinct_from_a_complete_empty_material_selection(lattice_env, case):
    def search(query, top, source):
        return {**material_search(query, top, source), 'response': rendition_page(case)}

    registry = CumulativeWorkRegistry(lattice_env['store'], None, search)
    item = registry.propose(material_proposal('text-coverage-' + case))
    receipt = item['coverage_receipt']
    assert {candidate['source'] for candidate in receipt['candidates']} == (
        {'octopus-materials'} if case in {'mixed', 'ready'} else set())
    assert receipt['corpus_policy']['evaluation_contract_version'] == 2
    if case in {'empty', 'ready'}:
        assert receipt['complete'] is True
        assert registry.reserve(item['work_id'], reserve_request(item))['state'] == 'active'
    else:
        assert receipt['complete'] is False
        assert [(issue['code'], issue['text_states']) for issue in receipt['issues']] == [
            ('MATERIAL_RENDITION_GAP', rendition_page(case)['evaluation']['text_coverage']['states'])]
        with pytest.raises(LatticeConflict, match='coverage is incomplete'):
            registry.reserve(item['work_id'], reserve_request(item))


@pytest.mark.parametrize('case', ['all', 'ready'])
def test_pending_legacy_reservation_rechecks_exact_material_evidence_without_search(lattice_env, monkeypatch, case):
    def search(query, top, source):
        return {**material_search(query, top, source), 'response': rendition_page(case)}

    registry = CumulativeWorkRegistry(lattice_env['store'], None, search)
    validate = material_corpus.candidates

    def legacy_validator(searches, *, max_results):
        matches, _, _ = validate(searches, max_results=max_results)
        return matches, [], True

    with monkeypatch.context() as legacy:
        legacy.setattr(material_corpus, 'TEXT_COVERAGE_VERSION', 1)
        legacy.setattr(material_corpus, 'candidates', legacy_validator)
        item = registry.propose(material_proposal('legacy-text-coverage-' + case))
    assert item['coverage_receipt']['complete'] is True
    assert item['coverage_receipt']['corpus_policy']['evaluation_contract_version'] == 1
    request = reserve_request(item)
    monkeypatch.setattr(registry, 'material_search', lambda *_: pytest.fail('reservation repeated search'))
    if case == 'ready':
        reserved = registry.reserve(item['work_id'], request)
        assert reserved['state'] == 'active' and reserved['coverage']['sha256'] == item['coverage']['sha256']
    else:
        with pytest.raises(LatticeConflict, match='retained material coverage does not establish complete renditions'):
            registry.reserve(item['work_id'], request)
        assert registry.get(item['work_id'])['state'] == 'proposed'


def test_interrupted_collection_reuses_a_retained_rendition_gap(lattice_env):
    calls = []

    def search(query, top, source):
        calls.append(query)
        if calls == ['first', 'second']:
            raise SystemExit(73)
        return {**material_search(query, top, source), 'response': rendition_page('all')}

    store = lattice_env['store']
    value = material_proposal('retained-rendition-gap').model_copy(update={'search_queries': ['first', 'second']})
    with pytest.raises(SystemExit) as stopped:
        CumulativeWorkRegistry(store, None, search).propose(value)
    assert stopped.value.code == 73
    item = CumulativeWorkRegistry(store, None, search).propose(value)
    assert calls == ['first', 'second', 'second']
    assert [issue['query'] for issue in item['coverage_receipt']['issues']
            if issue['code'] == 'MATERIAL_RENDITION_GAP'] == ['first', 'second']
    assert item['coverage_receipt']['complete'] is False


@pytest.mark.parametrize('interrupted', [False, True])
def test_vector_gap_retains_lexical_candidates_without_admitting_required_work(lattice_env, monkeypatch, interrupted):
    store = lattice_env['store']
    calls = []
    search = material_corpus.OctopusMaterialSearch('http://127.0.0.1:8000', binary='/fixture/installed-octopus-materials')
    interrupted_once = False

    def run(command, *, stdout, stderr, timeout, check):
        nonlocal interrupted_once
        query = json.loads(Path(command[command.index('--request') + 1]).read_text())['query']
        if query['op'] == 'bool':
            calls.append(('both', query['should'][0]['query']))
            stderr.write(canonical_bytes({'outcome': 'failed', 'code': 'VECTOR_INDEX_PENDING', 'reason': 'missing vectors'}))
            return SimpleNamespace(returncode=1)
        assert query['op'] == 'text' and timeout == 20.0
        if interrupted and query['query'] == 'second reading' and not interrupted_once:
            interrupted_once = True
            raise SystemExit(73)
        calls.append(('text', query['query']))
        body = library_page()
        body['legs'].pop()
        if query['query'] == 'second reading':
            body['results'][0]['id'] = 'mver_' + 'd' * 64
        stdout.write(canonical_bytes(body))
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(material_corpus.subprocess, 'run', run)
    value = material_proposal('partial-material').model_copy(update={'search_queries': ['first reading', 'second reading']})
    current = CumulativeWorkRegistry(store, lambda *_: pytest.fail('material scope only'), search)
    if interrupted:
        # Model work is never reached. Simulate the operator disappearing before
        # the second reply; the actual registry has committed the earlier ones.
        with pytest.raises(SystemExit) as abandoned:
            current.propose(value)
        assert abandoned.value.code == 73 and calls == [('both', 'first reading'), ('text', 'first reading')]
        current = CumulativeWorkRegistry(store, lambda *_: pytest.fail('material scope only'), search)

    item = current.propose(value)
    assert calls == [('both', 'first reading'), ('text', 'first reading'), ('text', 'second reading')]
    receipt = item['coverage_receipt']
    assert receipt['complete'] is False
    assert {row['candidate_ref'] for row in receipt['candidates']} == {
        'octopus:material:mver_' + 'a' * 64, 'octopus:material:mver_' + 'd' * 64}
    assert any(i['code'] == 'MATERIAL_LEXICAL_ONLY' for i in receipt['issues'])
    with pytest.raises(LatticeConflict, match='coverage is incomplete'):
        current.reserve(item['work_id'], reserve_request(item))


def test_lexical_observation_never_proves_required_coverage_and_rejects_substitution():
    search = material_search('earlier reading', 200, SOURCE)
    body = library_page()
    body['legs'].pop()
    request = material_corpus.OctopusMaterialSearch.lexical_request_for('earlier reading', 200, SOURCE)
    search.update(coverage_mode=material_corpus.LEXICAL_MODE, request=request,
                  request_sha256=sha256_bytes(canonical_bytes(request)), response=body)
    assert material_corpus.lexical_complete(search, max_results=200)
    candidates, issues, complete = material_corpus.candidates([search], max_results=200)
    assert len(candidates) == 1 and not complete and issues[0]['code'] == 'MATERIAL_LEXICAL_ONLY'
    search['request']['scopes'] = ['private']
    assert not material_corpus.lexical_complete(search, max_results=200)
    assert material_corpus.candidates([search], max_results=200)[0] == []


def test_untyped_search_failure_does_not_schedule_lexical_fallback(lattice_env, monkeypatch):
    calls = []

    def run(command, *, stdout, stderr, timeout, check):
        calls.append(command)
        stderr.write(canonical_bytes({'outcome': 'failed', 'code': 'SERVICE_REJECTED',
                                      'reason': 'untrusted text mentioning VECTOR_INDEX_PENDING'}))
        return SimpleNamespace(returncode=1)

    monkeypatch.setattr(material_corpus.subprocess, 'run', run)
    search = material_corpus.OctopusMaterialSearch('http://127.0.0.1:8000', binary='/fixture/installed-octopus-materials')
    registry = CumulativeWorkRegistry(lattice_env['store'], lambda *_: pytest.fail('material scope only'), search)
    item = registry.propose(material_proposal('untyped-material-failure'))
    assert len(calls) == 1 and not item['coverage_receipt']['complete']
    assert item['coverage_receipt']['candidates'] == []


def test_large_library_coverage_accepts_complete_evaluation_without_expiring_old_windows(lattice_env):
    def search(query, top, source):
        result = material_search(query, top, source)
        result['response'] = library_page()
        return result
    registry = CumulativeWorkRegistry(lattice_env['store'], lambda *args: pytest.fail('material-only source'), search)
    item = registry.propose(material_proposal('full-library-coverage'))
    assert item['coverage_receipt']['complete'] is True
    assert registry.reserve(item['work_id'], reserve_request(item))['state'] == 'active'
    # Complete old observations remain useful: changing the transport does not
    # invent a reason to repeat a completed source search.
    old = material_search('retained old query', 200, SOURCE)
    assert material_corpus.candidates([old], max_results=200)[2] is True


def test_complete_legacy_producer_window_keeps_its_original_coverage_interpretation():
    selected = WorkMaterialSourceV1(source='octopus-materials', scopes=['canon'], producer='canon-native')
    old = material_search('retained reading', 200, selected)
    # The legacy window counts six records removed by its producer filter.
    # Its text coverage correctly describes only the one selected record.
    old['response'].update(examined=7, filtered=6, after=7, ceiling=7)
    assert material_corpus.candidates([old], max_results=200)[2] is True


def test_interrupted_collector_keeps_completed_legacy_query_across_search_route_upgrade(lattice_env):
    calls = []
    class Before:
        request_for = staticmethod(material_corpus.OctopusMaterialSearch.request_for)
        def __call__(self, query, top, source):
            calls.append(('old', query))
            if query == 'pending-query':
                raise KeyboardInterrupt()
            return material_search(query, top, source)
    value = material_proposal('interrupted-route-upgrade').model_dump(mode='json')
    value['search_queries'] = ['completed-query', 'pending-query']
    proposal = WorkProposalV1.model_validate(value)
    registry = CumulativeWorkRegistry(lattice_env['store'], lambda *args: pytest.fail('material-only source'), Before())
    with pytest.raises(KeyboardInterrupt):
        registry.propose(proposal)
    class After:
        request_for = staticmethod(material_corpus.OctopusMaterialSearch.request_for)
        def __call__(self, query, top, source):
            calls.append(('new', query))
            result = material_search(query, top, source)
            result['response'] = library_page()
            return result
    registry.material_search = After()
    resumed = registry.propose(proposal)
    assert calls == [('old', 'completed-query'), ('old', 'pending-query'), ('new', 'pending-query')]
    assert resumed['coverage_receipt']['complete'] is True


@pytest.mark.parametrize('fault', ['omitted', 'delivery', 'scope-kind', 'request', 'selection', 'partial-counts', 'coverage-census', 'duplicate-hit'])
def test_false_full_library_success_cannot_reserve_work(lattice_env, fault):
    def search(query, top, source):
        result = material_search(query, top, source)
        value = result['response'] = library_page()
        if fault == 'omitted': value.update(matched=2, omitted=1, filtered=2499)
        if fault == 'delivery': value['delivery_complete'] = False
        if fault == 'scope-kind': value['evaluation']['scope'] = 'admitted-material-window'
        if fault == 'request': value['request_id'] = 'not-a-native-request'
        if fault == 'selection': value['legs'][1]['selection'] = 'unbounded-claim'
        if fault == 'partial-counts': value['examined'] = 1000
        if fault == 'coverage-census': value['evaluation']['text_coverage']['states'] = {'ready': 1000}
        if fault == 'duplicate-hit':
            value['results'] *= 2
            value.update(delivered=2, matched=2, filtered=2499)
        return result
    registry = CumulativeWorkRegistry(lattice_env['store'], lambda *args: pytest.fail('material-only source'), search)
    item = registry.propose(material_proposal('false-full-library-' + fault))
    assert item['coverage_receipt']['complete'] is False
    with pytest.raises(LatticeConflict, match='coverage is incomplete'):
        registry.reserve(item['work_id'], reserve_request(item))


def test_missing_installed_client_is_unavailable_not_empty(monkeypatch):
    monkeypatch.setattr(material_corpus.subprocess, 'run', lambda *args, **kwargs: (_ for _ in ()).throw(OSError('not installed')))
    search = material_corpus.OctopusMaterialSearch('http://127.0.0.1:8000', binary='/fixture/missing')
    result = search('earlier reading', 200, SOURCE)
    assert result['http_status'] is None
    _, issues, complete = material_corpus.candidates([result], max_results=200)
    assert complete is False and 'not installed' in issues[0]['cause']


def test_duplicate_collector_is_refused_before_search(lattice_env):
    registry = CumulativeWorkRegistry(lattice_env['store'], success_search())
    item = registry.propose(proposal('collector-lock'))
    path = lattice_env['config'].data_root / 'work-coverage-locks' / sha256_bytes(item['work_id'].encode())
    registry.corpus_search = lambda *args: pytest.fail('duplicate search executed')
    with path.open('a') as active:
        fcntl.flock(active, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(LatticeConflict, match='active coverage collector'):
            registry.refresh(item['work_id'], expected_revision=item['revision'])


def test_checkpoint_lookup_uses_existing_primary_index_without_schema_change(lattice_env):
    with lattice_env['store']._connect() as connection:
        before = list(connection.execute('SELECT type,name,sql FROM sqlite_schema ORDER BY type,name'))
    item = CumulativeWorkRegistry(lattice_env['store'], success_search()).propose(proposal('indexed-query-checkpoint'))
    with lattice_env['store']._connect() as connection:
        assert list(connection.execute('SELECT type,name,sql FROM sqlite_schema ORDER BY type,name')) == before
        plan = connection.execute('EXPLAIN QUERY PLAN SELECT block_id FROM context_blocks WHERE block_id GLOB ?',
                                  ('block_search_' + 'a' * 64 + '_*',)).fetchall()
        assert any('SEARCH' in row[3] and 'INDEX' in row[3] for row in plan)
    assert item['coverage_receipt']['complete'] is True


def test_source_outage_does_not_dispatch_every_remaining_query(lattice_env):
    calls = []
    def unavailable(query, top):
        calls.append(query)
        return failed_search(query, top)
    value = proposal('dependent-search-outage').model_dump(mode='json')
    value['search_queries'] = ['first-query', 'second-query', 'third-query']
    registry = CumulativeWorkRegistry(lattice_env['store'], unavailable)
    item = registry.propose(WorkProposalV1.model_validate(value))
    assert calls == ['first-query']
    assert item['coverage_receipt']['complete'] is False
    sources = item['coverage_receipt']['generated_object']['sources'][1:]
    records = [json.loads(lattice_env['store'].blobs.get(source['sha256'])) for source in sources]
    assert [record.get('attempted', True) for record in records] == [True, False, False]
    assert records[1]['response']['dependency_query'] == 'first-query'


def test_unavailable_conversation_source_does_not_stop_independent_material_search(lattice_env):
    calls = []
    def conversation(query, top):
        calls.append(('conversation', query))
        return failed_search(query, top)
    def material(query, top, source):
        calls.append(('material', query))
        return material_search(query, top, source)
    value = material_proposal('independent-source-coverage', union=True).model_dump(mode='json')
    value['search_queries'] = ['first-query', 'second-query']
    item = CumulativeWorkRegistry(lattice_env['store'], conversation, material).propose(WorkProposalV1.model_validate(value))
    assert calls == [('conversation', 'first-query'), ('material', 'first-query'), ('material', 'second-query')]
    assert item['coverage_receipt']['complete'] is False
    assert [candidate['source'] for candidate in item['coverage_receipt']['candidates']] == ['octopus-materials']


def test_expired_completed_query_is_retained_but_not_reused(lattice_env, monkeypatch):
    clock = [1000]
    monkeypatch.setattr('lattice.cumulative_work.time.time', lambda: clock[0])
    value = proposal('expired-search-checkpoint').model_dump(mode='json')
    value['search_queries'] = ['first-query', 'second-query']
    calls = []
    def interrupted(query, top):
        calls.append(query)
        if query == 'second-query':
            raise KeyboardInterrupt()
        return success_search()(query, top)
    registry = CumulativeWorkRegistry(lattice_env['store'], interrupted)
    with pytest.raises(KeyboardInterrupt):
        registry.propose(WorkProposalV1.model_validate(value))
    clock[0] += 3601
    registry.corpus_search = lambda query, top: calls.append(query) or success_search()(query, top)
    item = registry.propose(WorkProposalV1.model_validate(value))
    assert calls == ['first-query', 'second-query', 'first-query', 'second-query']
    assert item['coverage_receipt']['collection_started_epoch'] == 4601


def _kill_collector_at_boundary(command, diagnostics):
    """Keep native startup evidence before assertions or process cleanup."""
    diagnostics.mkdir()
    cwd = Path(__file__).parents[1]
    (diagnostics / 'command.json').write_text(json.dumps({'command': command, 'cwd': str(cwd)}, indent=2))
    ready, line = False, b''
    started = time.monotonic()
    with (diagnostics / 'stderr.txt').open('wb') as errors:
        child = subprocess.Popen(command, cwd=cwd, env={**os.environ, 'PYTHONPATH': str(cwd)},
                                 stdout=subprocess.PIPE, stderr=errors, bufsize=0)
        try:
            ready = bool(select.select([child.stdout], [], [], 10)[0])
            line = child.stdout.readline() if ready else b''
            (diagnostics / 'stdout.txt').write_bytes(line)
            before = {'command': command, 'pid': child.pid, 'deadline_seconds': 10,
                      'elapsed_seconds': time.monotonic()-started, 'stdout_ready': ready,
                      'timed_out': not ready, 'returncode': child.poll(),
                      'stdout': line.decode('utf-8', errors='replace'),
                      'stderr': (diagnostics / 'stderr.txt').read_text(errors='replace')}
            (diagnostics / 'before-assert.json').write_text(json.dumps(before, indent=2))
            assert ready, f'child did not reach its second request; diagnostics: {diagnostics}'
            assert line.strip() == b'SECOND_REQUEST_ACTIVE', f'child startup/boundary failed; diagnostics: {diagnostics}'
            os.kill(child.pid, signal.SIGKILL)
            child.wait(timeout=5)
            assert child.returncode == -signal.SIGKILL
        finally:
            before_cleanup = child.poll()
            cleanup = 'already-exited'
            if before_cleanup is None:
                # EOF can precede final process reaping. Preserve an actual
                # startup exit instead of racing it with a cleanup SIGKILL.
                if ready and not line:
                    try:
                        child.wait(timeout=5)
                        cleanup = 'settled-after-eof'
                    except subprocess.TimeoutExpired:
                        child.kill(); child.wait(timeout=5)
                        cleanup = 'killed-after-eof-wait'
                else:
                    child.kill(); child.wait(timeout=5)
                    cleanup = 'killed'
            tail = child.stdout.read()
            child.stdout.close()
            (diagnostics / 'stdout.txt').write_bytes(line + tail)
            after = {'command': command, 'pid': child.pid, 'deadline_seconds': 10,
                     'returncode_before_cleanup': before_cleanup, 'returncode': child.returncode,
                     'cleanup': cleanup, 'stdout_ready': ready, 'timed_out': not ready,
                     'elapsed_seconds': time.monotonic()-started,
                     'stdout': (line + tail).decode('utf-8', errors='replace'),
                     'stderr': (diagnostics / 'stderr.txt').read_text(errors='replace')}
            (diagnostics / 'after-cleanup.json').write_text(json.dumps(after, indent=2))


def test_collector_startup_failure_retains_native_diagnostics_before_assertion(tmp_path):
    script = tmp_path / 'startup-failure.py'
    script.write_text("import sys\nsys.stderr.write('PLANTED_COLLECTOR_STARTUP_FAILURE\\n')\nsys.exit(7)\n")
    command = [sys.executable, str(script)]
    diagnostics = tmp_path / 'diagnostics'
    with pytest.raises(AssertionError, match='startup/boundary failed'):
        _kill_collector_at_boundary(command, diagnostics)
    before = json.loads((diagnostics / 'before-assert.json').read_text())
    after = json.loads((diagnostics / 'after-cleanup.json').read_text())
    assert before['command'] == after['command'] == command
    assert before['deadline_seconds'] == after['deadline_seconds'] == 10
    assert after['returncode'] == 7 and after['stdout'] == ''
    assert 'PLANTED_COLLECTOR_STARTUP_FAILURE' in before['stderr'] == after['stderr']
    assert (diagnostics / 'stderr.txt').read_bytes() == b'PLANTED_COLLECTOR_STARTUP_FAILURE\n'


def test_killed_collector_preserves_first_response_for_a_new_operator(lattice_env, tmp_path):
    value = proposal('kill-after-first-response').model_dump(mode='json')
    value['search_queries'] = ['first-query', 'active-second-query']
    request = tmp_path / 'request.json'
    request.write_text(json.dumps(value))
    response = tmp_path / 'response.json'
    response.write_text(json.dumps(success_search()('first-query', 200)))
    script = tmp_path / 'collector.py'
    script.write_text('''import json,sys,threading
from pathlib import Path
from lattice.config import LatticeConfig
from lattice.store import LatticeStore
from lattice.cumulative_work import CumulativeWorkRegistry
from lattice.cumulative_work_contracts import WorkProposalV1
store=LatticeStore(LatticeConfig(data_root=Path(sys.argv[1]),port=9010,axisvi_root=None))
request=WorkProposalV1.model_validate_json(Path(sys.argv[2]).read_text())
def search(query,top):
    if query=='active-second-query':
        print('SECOND_REQUEST_ACTIVE',flush=True)
        threading.Event().wait(60)
    return json.loads(Path(sys.argv[3]).read_text())
CumulativeWorkRegistry(store,search).propose(request)
''')
    command = [sys.executable, str(script), str(lattice_env['config'].data_root), str(request), str(response)]
    _kill_collector_at_boundary(command, tmp_path / 'collector-diagnostics')
    with lattice_env['store']._connect() as connection:
        roots = {row[0] for row in connection.execute("SELECT content_sha256 FROM context_blocks WHERE semantic_type IN ('cumulative-work-search-intent','cumulative-work-corpus-search')")}
        assert len(roots) == 3  # Two requests and the completed first response.
        assert roots <= referenced_blob_digests(connection, lattice_env['config'].blobs)
    calls = []
    def resumed(query, top):
        calls.append(query)
        return success_search()(query, top)
    fresh = CumulativeWorkRegistry(lattice_env['store'], resumed)
    item = fresh.propose(WorkProposalV1.model_validate(value))
    assert calls == ['active-second-query']
    assert item['coverage_receipt']['complete'] is True
    assert item['work_id'] == cumulative_work_id(value['idempotency_key'])
