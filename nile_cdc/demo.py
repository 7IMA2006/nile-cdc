"""Seeded synthetic end-to-end recovery exercise in a fresh temporary directory."""
import argparse
from contextlib import closing
import json
from pathlib import Path
import random
import tempfile
import time
from .core import Source,Replica,connect


def run(events=1000,seed=42):
    rng=random.Random(seed);started=time.monotonic();batches=0
    with tempfile.TemporaryDirectory() as path:
        s=Source(Path(path)/'source.db');r=Replica(Path(path)/'replica.db')
        for i in range(events):
            oid=str(rng.randrange(100))
            if rng.random()<.25:s.mutate(oid,delete=True,key=str(i))
            else:s.mutate(oid,amount_cents=rng.randrange(100000),status=rng.choice(['new','paid','cancelled']),key=str(i))
        def fail(p):
            if p=='before_checkpoint_commit':raise RuntimeError('injected rollback')
        try:r.replicate(s,50,hook=fail)
        except RuntimeError:pass
        with closing(connect(r.path)) as c:rollback_clean=c.execute('SELECT count(*) FROM orders').fetchone()[0]==0
        while True:
            result=r.replicate(s,73);batches+=1
            if not result['lag_events']:break
        replay=r.replicate(s)['applied']
        check=r.reconcile(s)
        with closing(connect(r.path)) as c:
            revenue=c.execute("SELECT coalesce(sum(amount_cents),0) FROM orders WHERE status='paid'").fetchone()[0]
        return dict(scope='synthetic local functional recovery smoke, not throughput benchmark or business revenue',seed=seed,events=events,batches=batches,rollback_clean=rollback_clean,replay_applied=replay,reconciliation=check,synthetic_paid_balance_cents=revenue,elapsed_seconds=round(time.monotonic()-started,3))

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--output');args=p.parse_args()
    result=run();text=json.dumps(result,indent=2)
    if args.output:Path(args.output).write_text(text+'\n')
    print(text)
    if not result['rollback_clean'] or result['replay_applied'] or result['reconciliation']['status']!='matched':raise SystemExit(1)
