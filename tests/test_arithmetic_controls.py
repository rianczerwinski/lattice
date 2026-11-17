"""Parent-only economical sensitivity controls, not production regressions."""
import pytest

from lattice.finalization_tail import Tail
from test_finalizer_growth_nonzero import test_finalizer_union_preserves_nonzero_bases_and_arena_overlap as check_union


@pytest.mark.parametrize('fault',['omit-base','double-arena'])
def test_union_oracle_rejects_named_arithmetic_fault(tmp_path,monkeypatch,fault):
    original=Tail.total
    def faulty_total(tail):
        if 'ledger_growth_floor' not in tail.body:
            return original(tail)
        overlap=tail.body['ledger_overlap']
        arena=tail.body['arena_charge']
        if fault=='omit-base':
            return (tail.body['ledger_growth_floor']+max(0,arena-tail.body['ledger_arena_overlap'])
                +sum(max(0,row['amount']-overlap.get(key,0)) for key,row in tail.body['members'].items()))
        return (tail.body['ledger_growth_floor']+arena
            +sum(max(0,row['amount']-row['base']-overlap.get(key,0)) for key,row in tail.body['members'].items()))
    monkeypatch.setattr(Tail,'total',faulty_total)
    with pytest.raises(AssertionError,match='nonzero-base/arena inode union differs'):
        check_union(tmp_path,'partial')
