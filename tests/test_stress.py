import pytest
from nile_cdc.stress import run


def test_concurrent_pipeline_workload():
    result=run(1000,writers=4,replicators=2,batch_size=10)
    assert result['checkpoint']==1000
    assert result['reconciliation']['status']=='matched'

@pytest.mark.parametrize('settings',[dict(events=0),dict(writers=True),dict(replicators=9),dict(batch_size=10001)])
def test_budget_rejected(settings):
    with pytest.raises(ValueError):run(**settings)
