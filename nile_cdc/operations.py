"""Read-only operational status and bounded local SQLite online backups."""
from contextlib import closing
import math
import os
from pathlib import Path
import sqlite3
import time
from .core import ContractError,connect


def readonly(path):
    path=Path(path).resolve()
    if not path.is_file():raise FileNotFoundError(path)
    c=sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=5,isolation_level=None)
    c.row_factory=sqlite3.Row
    c.execute('PRAGMA query_only=ON')
    return c


def status(source_path,replica_path):
    # These are separate read snapshots, not a cross-DB consistent transaction.
    with closing(readonly(source_path)) as c:
        c.execute('BEGIN');source_id=c.execute('SELECT id FROM identity').fetchone()[0]
        high=c.execute('SELECT coalesce(max(seq),0) FROM outbox').fetchone()[0]
        events=c.execute('SELECT count(*) FROM outbox').fetchone()[0]
        orders=c.execute('SELECT count(*) FROM orders').fetchone()[0]
    with closing(readonly(replica_path)) as c:
        c.execute('BEGIN');cp=c.execute('SELECT * FROM checkpoint').fetchone()
        rows=c.execute('SELECT count(*) FROM orders').fetchone()[0]
    seq=cp['seq'] if cp else 0
    same=cp is None or cp['source_id']==source_id
    return dict(source_events=events,source_highwater=high,checkpoint=seq,
                lag_events=max(0,high-seq) if same and seq<=high else None,
                source_identity_matches=same,history_regressed=seq>high,
                source_orders=orders,replica_orders=rows,
                scope='separate local read snapshots, not reconciliation')


def backup(path,destination,*,max_seconds=30):
    if type(max_seconds) not in (int,float) or not math.isfinite(max_seconds) or max_seconds<=0:raise ContractError('positive finite backup deadline required')
    source=Path(path).resolve();dest=Path(destination).resolve()
    if source==dest:raise ContractError('backup destination must differ')
    deadline=time.monotonic()+max_seconds
    with closing(readonly(source)) as c:
        role=c.execute('SELECT role,schema_version FROM cdc_metadata').fetchone()
        if not role or role['schema_version']!=1:raise ContractError('unsupported source schema')
        dest.parent.mkdir(parents=True,exist_ok=True)
        fd=os.open(dest,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600);os.close(fd)
        try:
            with closing(sqlite3.connect(dest)) as target:
                def progress(*args):
                    if time.monotonic()>=deadline:raise TimeoutError('cooperative backup deadline exceeded')
                c.backup(target,pages=128,progress=progress,sleep=.05)
                if target.execute('PRAGMA integrity_check').fetchall()!=[('ok',)]:raise RuntimeError('backup integrity failure')
        except BaseException:
            dest.unlink(missing_ok=True);raise
    return dict(path=str(dest),role=role['role'],schema_version=role['schema_version'])


if __name__=='__main__':
    import argparse,json
    p=argparse.ArgumentParser(description=__doc__);sub=p.add_subparsers(dest='command',required=True)
    s=sub.add_parser('status');s.add_argument('--source',required=True);s.add_argument('--replica',required=True)
    b=sub.add_parser('backup');b.add_argument('--input',required=True);b.add_argument('--output',required=True);b.add_argument('--max-seconds',type=float,default=30)
    a=p.parse_args()
    result=status(a.source,a.replica) if a.command=='status' else backup(a.input,a.output,max_seconds=a.max_seconds)
    print(json.dumps(result,indent=2))
