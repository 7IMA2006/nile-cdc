import json
import subprocess
import sys
import pytest
from contextlib import closing
from nile_cdc.core import connect,digest,ContractError



def test_cli_end_to_end(tmp_path):
    base=[sys.executable,'-m','nile_cdc','--source',str(tmp_path/'s.db'),'--replica',str(tmp_path/'r.db')]
    def call(*args):return subprocess.run(base+list(args),capture_output=True,text=True,timeout=10)
    assert call('upsert','a','--amount-cents','100','--status','paid','--key','a').returncode==0
    assert call('reconcile').returncode==2
    assert json.loads(call('replicate').stdout)['applied']==1
    assert json.loads(call('reconcile').stdout)['status']=='matched'
    assert call('delete','a','--key','delete').returncode==0
    assert call('replicate').returncode==0
    assert json.loads(call('reconcile').stdout)['source_rows']==0

@pytest.mark.parametrize('body',['[]','null','"text"','123'])
def test_nonobject_event_rejected_atomically(pair,body):
    s,r=pair;s.mutate('1',amount_cents=100,status='paid',key='1')
    with closing(connect(s.path)) as c:c.execute('UPDATE outbox SET body=?,sha256=?',(body,digest(body)))
    with pytest.raises(ContractError):r.replicate(s)
