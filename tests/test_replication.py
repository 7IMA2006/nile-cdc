import json
import random
import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import pytest
from nile_cdc.core import Source,Replica,ContractError,Divergence,connect,digest

def put(s,i=1,**kw):return s.mutate(str(i),amount_cents=kw.get('amount',1200),status='paid',key=kw.get('key',str(i)))

def test_update_delete_recreate_tombstone_and_restart(pair):
    s,r=pair;put(s);s.mutate('1',delete=True,key='delete');put(s,key='recreate',amount=1500)
    assert r.reconcile(s)['status']=='not_comparable'
    while r.replicate(s,batch_size=1)['lag_events']:pass
    assert Replica(r.path).reconcile(Source(s.path))['status']=='matched'
    with closing(connect(r.path)) as c:assert tuple(c.execute('SELECT * FROM orders').fetchone())==('1',3,1500,'paid')

def test_idempotent_request_and_different_intent(pair):
    s,r=pair;assert put(s)==put(s)
    with pytest.raises(ContractError):put(s,amount=1)
    assert r.replicate(s)['applied']==1
    assert r.replicate(s)['applied']==0

@pytest.mark.parametrize('point',['after_source_write','before_source_commit'])
def test_source_write_and_outbox_rollback_together(pair,point):
    s,r=pair
    def crash(p):
        if p==point:raise RuntimeError('injected')
    with pytest.raises(RuntimeError):s.mutate('a',amount_cents=1,status='new',key='a',hook=crash)
    assert r.replicate(s)['applied']==0
    with closing(connect(s.path)) as c:
        for table in ['orders','versions','outbox','requests']:assert c.execute('SELECT count(*) FROM '+table).fetchone()[0]==0

@pytest.mark.parametrize('point',['after_replica_write','before_checkpoint_commit'])
def test_replica_and_checkpoint_rollback_together(pair,point):
    s,r=pair;put(s)
    def crash(p):
        if p==point:raise RuntimeError('injected')
    with pytest.raises(RuntimeError):r.replicate(s,hook=crash)
    with closing(connect(r.path)) as c:
        for table in ['orders','versions','checkpoint']:assert c.execute('SELECT count(*) FROM '+table).fetchone()[0]==0
    assert r.replicate(s)['applied']==1
    assert r.reconcile(s)['status']=='matched'


def test_lost_response_after_commit_replay_does_not_reapply(pair):
    s,r=pair;put(s)
    def crash(p):
        if p=='after_checkpoint_commit':raise RuntimeError('lost response')
    with pytest.raises(RuntimeError):r.replicate(s,hook=crash)
    assert r.replicate(s)['applied']==0
    assert r.reconcile(s)['status']=='matched'

@pytest.mark.parametrize('target',['source','replica'])
def test_real_process_death_before_commit_rolls_back(pair,target):
    s,r=pair
    if target=='replica':put(s)
    code='''import os,sys
from nile_cdc.core import Source,Replica
s=Source(sys.argv[1]);r=Replica(sys.argv[2])
def kill(point):os._exit(37)
if sys.argv[3]=='source':s.mutate('a',amount_cents=1,status='new',key='a',hook=kill)
else:r.replicate(s,hook=kill)
'''
    result=subprocess.run([sys.executable,'-c',code,str(s.path),str(r.path),target],timeout=10)
    assert result.returncode==37
    assert r.replicate(s)['applied']==(1 if target=='replica' else 0)
    assert r.reconcile(s)['status']=='matched'


def test_concurrent_replicators_serialize_checkpoint(pair):
    s,r=pair
    for i in range(40):put(s,i)
    with ThreadPoolExecutor(4) as p:results=list(p.map(lambda _:r.replicate(s,10),range(4)))
    assert sum(x['applied'] for x in results)==40
    assert r.reconcile(s)['status']=='matched'

@pytest.mark.parametrize('kind',['checksum','schema','gap','version'])
def test_poison_event_stops_whole_batch_without_skipping(pair,kind):
    s,r=pair;put(s);put(s,2)
    with closing(connect(s.path)) as c:
        if kind=='gap':c.execute('DELETE FROM outbox WHERE seq=1')
        elif kind=='checksum':c.execute("UPDATE outbox SET sha256='bad' WHERE seq=2")
        else:
            body=json.loads(c.execute('SELECT body FROM outbox WHERE seq=2').fetchone()[0])
            body['schema' if kind=='schema' else 'version']=2
            text=json.dumps(body)
            c.execute('UPDATE outbox SET body=?,sha256=? WHERE seq=2',(text,digest(text)))
    with pytest.raises((ContractError,Divergence)):r.replicate(s)
    with closing(connect(r.path)) as c:assert c.execute('SELECT count(*) FROM orders').fetchone()[0]==0


def test_wrong_source_and_regressed_history_rejected(pair,tmp_path):
    s,r=pair;put(s);r.replicate(s)
    with pytest.raises(Divergence):r.replicate(Source(tmp_path/'other.db'))
    with closing(connect(s.path)) as c:c.execute('DELETE FROM outbox')
    with pytest.raises(Divergence):r.replicate(s)


def test_reconciliation_detects_corruption_including_tombstones(pair):
    s,r=pair;put(s);s.mutate('gone',delete=True,key='gone');r.replicate(s)
    with closing(connect(r.path)) as c:c.execute("UPDATE versions SET version=9 WHERE order_id='gone'")
    assert r.reconcile(s)['status']=='mismatch'

@pytest.mark.parametrize('amount',[True,-1,1.2,float('nan'),10**12+1])
def test_bad_money_rejected(pair,amount):
    with pytest.raises(ContractError):put(pair[0],amount=amount)

@pytest.mark.parametrize('seed',range(5))
def test_randomized_updates_deletes_retry_and_batching(pair,seed):
    s,r=pair;rng=random.Random(seed)
    for i in range(100):
        oid=str(rng.randrange(12))
        if rng.random()<.3:s.mutate(oid,delete=True,key=str(i))
        else:s.mutate(oid,amount_cents=rng.randrange(10000),status=rng.choice(['new','paid','cancelled']),key=str(i))
        if rng.random()<.3:r.replicate(s,rng.randrange(1,15))
    while r.replicate(s,7)['lag_events']:pass
    assert r.reconcile(s)['status']=='matched'


def test_roles_and_unknown_databases_not_silently_adopted(pair,tmp_path):
    s,r=pair
    with pytest.raises(ContractError):Replica(s.path)
    with pytest.raises(ContractError):Source(r.path)
    unrelated=tmp_path/'unrelated.db'
    with closing(connect(unrelated)) as c:c.execute('CREATE TABLE personal_data(id INTEGER)')
    with pytest.raises(ContractError):Source(unrelated)


def test_future_database_schema_rejected(pair):
    s,r=pair
    with closing(connect(r.path)) as c:c.execute('UPDATE cdc_metadata SET schema_version=2')
    with pytest.raises(ContractError):Replica(r.path)


def test_concurrent_source_requests_have_one_intent(pair):
    s,r=pair
    with ThreadPoolExecutor(8) as pool:seqs=list(pool.map(lambda _:put(s),range(20)))
    assert set(seqs)=={1}
    assert r.replicate(s)['applied']==1


def test_real_process_death_after_commit_restarts_without_duplicate(pair):
    s,r=pair;put(s)
    code='''import os,sys
from nile_cdc.core import Source,Replica
s=Source(sys.argv[1]);r=Replica(sys.argv[2])
def kill(point):
    if point=='after_checkpoint_commit':os._exit(37)
r.replicate(s,hook=kill)
'''
    result=subprocess.run([sys.executable,'-c',code,str(s.path),str(r.path)],timeout=10)
    assert result.returncode==37
    assert Replica(r.path).replicate(Source(s.path))['applied']==0
    assert r.reconcile(s)['status']=='matched'


def test_checkpoint_anchor_rewrite_is_not_silently_ignored(pair):
    s,r=pair;put(s);r.replicate(s)
    with closing(connect(s.path)) as c:c.execute("UPDATE outbox SET sha256='changed' WHERE seq=1")
    with pytest.raises(Divergence,match='anchor'):r.replicate(s)
