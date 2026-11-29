"""Sustained local concurrent functional workload, never a capacity claim."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
from pathlib import Path
import platform
import sqlite3
import tempfile
import threading
import time
from .core import Source,Replica,connect


def run(events=10000,writers=4,replicators=2,batch_size=250):
    if any(type(v) is not int or v<=0 for v in [events,writers,replicators,batch_size]):raise ValueError('positive integer workload settings required')
    if events>100000 or writers>16 or replicators>8 or batch_size>10000:raise ValueError('workload exceeds local safety budget')
    with tempfile.TemporaryDirectory() as root:
        s=Source(Path(root)/'source.db');r=Replica(Path(root)/'replica.db')
        done=threading.Event();stop=threading.Event();lock=threading.Lock();metrics={'applied':0,'batches':0,'rollbacks':0,'ambiguous_responses':0,'max_snapshot_lag':0};started=time.monotonic()
        def writer(offset):
            for i in range(offset,events,writers):
                if stop.is_set():break
                # Each producer owns a disjoint partition, deterministic final state.
                oid=f'{offset}:{(i//writers)%250}'
                if i%11==0:s.mutate(oid,delete=True,key=str(i))
                else:s.mutate(oid,amount_cents=i,status='paid',key=str(i))
        def consumer():
            step=0
            try:
                while not stop.is_set():
                    step+=1;injected=False;has_rows=False
                    def fault(point):
                        nonlocal injected,has_rows
                        if point=='after_replica_write':has_rows=True
                        if has_rows and step%37==0 and point=='before_checkpoint_commit':injected=True;raise RuntimeError('injected rollback')
                        if has_rows and step%53==0 and point=='after_checkpoint_commit':injected=True;raise RuntimeError('injected lost response')
                    try:state=r.replicate(s,batch_size,hook=fault)
                    except RuntimeError as exc:
                        if not injected:raise
                        with lock:metrics['rollbacks' if 'rollback' in str(exc) else 'ambiguous_responses']+=1
                        continue
                    with lock:
                        metrics['applied']+=state['applied'];metrics['batches']+=1
                        metrics['max_snapshot_lag']=max(metrics['max_snapshot_lag'],state['lag_events'])
                    if done.is_set() and state['lag_events']==0:break
                    if state['applied']==0:time.sleep(.01)
            except BaseException:stop.set();raise
        with ThreadPoolExecutor(writers+replicators) as pool:
            consumers=[pool.submit(consumer) for i in range(replicators)]
            producers=[pool.submit(writer,i) for i in range(writers)]
            try:
                for future in producers:future.result(timeout=120)
                done.set()
                for future in consumers:future.result(timeout=120)
            finally:stop.set();done.set()
        elapsed=time.monotonic()-started
        check=r.reconcile(s)
        with closing(connect(r.path)) as c:
            cp=c.execute('SELECT seq FROM checkpoint').fetchone()[0]
            state_rows=c.execute('SELECT count(*) FROM versions').fetchone()[0]
        if check['status']!='matched' or cp!=events:raise RuntimeError('functional workload invariant failed')
        return dict(scope='one local concurrent functional run with injected rollback/response loss; not controlled capacity or production latency',events=events,writers=writers,replicators=replicators,batch_size=batch_size,metrics=metrics,checkpoint=cp,entity_versions=state_rows,reconciliation=check,elapsed_seconds=round(elapsed,4),events_per_elapsed_second=round(events/elapsed,2),environment=dict(python=platform.python_version(),sqlite=sqlite3.sqlite_version,platform=platform.platform()))

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--events',type=int,default=10000);p.add_argument('--output');a=p.parse_args()
    result=run(a.events);text=json.dumps(result,indent=2)
    if a.output:Path(a.output).write_text(text+'\n')
    print(text)
