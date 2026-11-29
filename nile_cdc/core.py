"""Transactional outbox -> transactional analytical replica, standard library only."""
from contextlib import contextmanager,closing
import hashlib
import json
from pathlib import Path
import sqlite3
import uuid

class ContractError(ValueError):pass
class Divergence(RuntimeError):pass


def connect(path):
    c=sqlite3.connect(str(path),timeout=5,isolation_level=None)
    c.row_factory=sqlite3.Row
    c.execute('PRAGMA foreign_keys=ON')
    c.execute('PRAGMA synchronous=FULL')
    return c


@contextmanager
def transaction(c,write=True):
    c.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
    try:
        yield c
        c.execute('COMMIT')
    except BaseException:
        if c.in_transaction:c.execute('ROLLBACK')
        raise


def validate(order_id,amount=None,status=None):
    if not isinstance(order_id,str) or not order_id.strip() or len(order_id)>100:
        raise ContractError('order_id must have 1..100 nonblank characters')
    if amount is not None and (type(amount) is not int or not 0<=amount<=10**12):
        raise ContractError('amount_cents must be integer 0..10^12')
    if status is not None and (not isinstance(status,str) or status not in {'new','paid','cancelled'}):
        raise ContractError('unsupported status')


def digest(body):return hashlib.sha256(body.encode()).hexdigest()


def initialize_role(c,role):
    with transaction(c):
        # Refuse to adopt an unrelated populated database.
        tables={r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")}
        if tables and 'cdc_metadata' not in tables:
            raise ContractError('Refusing to adopt unmarked database; choose a fresh path')
        c.execute('CREATE TABLE IF NOT EXISTS cdc_metadata(singleton INTEGER PRIMARY KEY CHECK(singleton=1),role TEXT NOT NULL,schema_version INTEGER NOT NULL)')
        row=c.execute('SELECT role,schema_version FROM cdc_metadata').fetchone()
        if row and (row['role']!=role or row['schema_version']!=1):
            raise ContractError('Database role/schema mismatch; migrations are explicit, not automatic')
        if not row:c.execute('INSERT INTO cdc_metadata VALUES(1,?,1)',(role,))


class Source:
    def __init__(self,path):
        self.path=Path(path);self.path.parent.mkdir(parents=True,exist_ok=True)
        with closing(connect(path)) as c:
            initialize_role(c,'source')
            c.execute('PRAGMA journal_mode=WAL')
            c.executescript('''
            CREATE TABLE IF NOT EXISTS identity(id TEXT PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS versions(order_id TEXT PRIMARY KEY,version INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS orders(order_id TEXT PRIMARY KEY,version INTEGER NOT NULL,amount_cents INTEGER NOT NULL,status TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS outbox(seq INTEGER PRIMARY KEY AUTOINCREMENT,body TEXT NOT NULL,sha256 TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS requests(key TEXT PRIMARY KEY,digest TEXT NOT NULL,seq INTEGER NOT NULL);
            ''')
            with transaction(c):
                if not c.execute('SELECT 1 FROM identity').fetchone():c.execute('INSERT INTO identity VALUES(?)',(str(uuid.uuid4()),))

    def mutate(self,order_id,*,amount_cents=None,status=None,delete=False,key,hook=lambda point:None):
        validate(order_id,amount_cents,status)
        if type(delete) is not bool:raise ContractError('delete must be bool')
        if delete and (amount_cents is not None or status is not None):raise ContractError('delete cannot carry a value')
        if not delete and (amount_cents is None or status is None):raise ContractError('upsert requires complete value')
        if not isinstance(key,str) or not key.strip() or len(key)>200:raise ContractError('idempotency key required, <=200 characters')
        intent=json.dumps([order_id,amount_cents,status,delete],separators=(',',':'))
        with closing(connect(self.path)) as c,transaction(c):
            old=c.execute('SELECT * FROM requests WHERE key=?',(key,)).fetchone()
            if old:
                if old['digest']!=digest(intent):raise ContractError('idempotency key reused with different intent')
                return old['seq']
            row=c.execute('SELECT version FROM versions WHERE order_id=?',(order_id,)).fetchone()
            version=(row['version'] if row else 0)+1
            c.execute('INSERT INTO versions VALUES(?,?) ON CONFLICT(order_id) DO UPDATE SET version=excluded.version',(order_id,version))
            if delete:c.execute('DELETE FROM orders WHERE order_id=?',(order_id,))
            else:c.execute('INSERT INTO orders VALUES(?,?,?,?) ON CONFLICT(order_id) DO UPDATE SET version=excluded.version,amount_cents=excluded.amount_cents,status=excluded.status',(order_id,version,amount_cents,status))
            hook('after_source_write')
            event=dict(schema=1,order_id=order_id,version=version,operation='delete' if delete else 'upsert',amount_cents=amount_cents,status=status)
            body=json.dumps(event,sort_keys=True,separators=(',',':'))
            seq=c.execute('INSERT INTO outbox(body,sha256) VALUES(?,?)',(body,digest(body))).lastrowid
            c.execute('INSERT INTO requests VALUES(?,?,?)',(key,digest(intent),seq))
            hook('before_source_commit')
            return seq


def decode(row):
    if digest(row['body'])!=row['sha256']:raise ContractError('event checksum mismatch')
    try:event=json.loads(row['body'])
    except (ValueError,TypeError) as e:raise ContractError('invalid event JSON') from e
    if not isinstance(event,dict):raise ContractError('event must be an object')
    if set(event)!={'schema','order_id','version','operation','amount_cents','status'} or type(event['schema']) is not int or event['schema']!=1:
        raise ContractError('unsupported event schema')
    if type(event['version']) is not int or event['version']<1:raise ContractError('invalid entity version')
    validate(event['order_id'],event['amount_cents'],event['status'])
    if event['operation']=='delete':
        if event['amount_cents'] is not None or event['status'] is not None:raise ContractError('delete carries value')
    elif event['operation']=='upsert':
        if event['amount_cents'] is None or event['status'] is None:raise ContractError('upsert missing value')
    else:raise ContractError('invalid operation')
    return event


class Replica:
    def __init__(self,path):
        self.path=Path(path);self.path.parent.mkdir(parents=True,exist_ok=True)
        with closing(connect(path)) as c:
            initialize_role(c,'replica')
            c.execute('PRAGMA journal_mode=WAL')
            c.executescript('''
            CREATE TABLE IF NOT EXISTS checkpoint(singleton INTEGER PRIMARY KEY CHECK(singleton=1),source_id TEXT NOT NULL,seq INTEGER NOT NULL,anchor_sha256 TEXT);
            CREATE TABLE IF NOT EXISTS orders(order_id TEXT PRIMARY KEY,version INTEGER NOT NULL,amount_cents INTEGER NOT NULL,status TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS versions(order_id TEXT PRIMARY KEY,version INTEGER NOT NULL);
            ''')

    def replicate(self,source,batch_size=100,hook=lambda point:None):
        if type(batch_size) is not int or not 1<=batch_size<=10000:raise ContractError('batch_size must be 1..10000')
        if self.path.resolve()==source.path.resolve():raise ContractError('source and replica must differ')
        with closing(connect(self.path)) as target,transaction(target):
            cp=target.execute('SELECT * FROM checkpoint').fetchone()
            seq=cp['seq'] if cp else 0
            with closing(connect(source.path)) as src,transaction(src,write=False):
                source_id=src.execute('SELECT id FROM identity').fetchone()['id']
                if cp and cp['source_id']!=source_id:raise Divergence('source identity changed; use a new replica')
                high=src.execute('SELECT coalesce(max(seq),0) FROM outbox').fetchone()[0]
                if seq>high:raise Divergence('source history regressed behind checkpoint')
                anchor=src.execute('SELECT sha256 FROM outbox WHERE seq=?',(seq,)).fetchone() if seq else None
                if seq and (not anchor or anchor['sha256']!=cp['anchor_sha256']):
                    raise Divergence('checkpoint anchor changed or removed; source restore needs a new replica')
                rows=src.execute('SELECT * FROM outbox WHERE seq>? ORDER BY seq LIMIT ?',(seq,batch_size)).fetchall()
            for row in rows:
                if row['seq']!=seq+1:raise Divergence('outbox sequence gap; retention or tampering unsupported')
                event=decode(row)
                prev=target.execute('SELECT version FROM versions WHERE order_id=?',(event['order_id'],)).fetchone()
                if event['version']!=(prev['version'] if prev else 0)+1:raise Divergence('entity version gap')
                target.execute('INSERT INTO versions VALUES(?,?) ON CONFLICT(order_id) DO UPDATE SET version=excluded.version',(event['order_id'],event['version']))
                if event['operation']=='delete':target.execute('DELETE FROM orders WHERE order_id=?',(event['order_id'],))
                else:target.execute('INSERT INTO orders VALUES(?,?,?,?) ON CONFLICT(order_id) DO UPDATE SET version=excluded.version,amount_cents=excluded.amount_cents,status=excluded.status',(event['order_id'],event['version'],event['amount_cents'],event['status']))
                hook('after_replica_write')
                seq=row['seq']
            anchor_sha=rows[-1]['sha256'] if rows else (cp['anchor_sha256'] if cp else None)
            target.execute('INSERT INTO checkpoint VALUES(1,?,?,?) ON CONFLICT(singleton) DO UPDATE SET seq=excluded.seq,anchor_sha256=excluded.anchor_sha256',(source_id,seq,anchor_sha))
            hook('before_checkpoint_commit')
        hook('after_checkpoint_commit')
        return dict(applied=len(rows),checkpoint=seq,source_highwater=high,lag_events=high-seq)

    def reconcile(self,source):
        # Compare only consistent snapshots at the same highwater; never claim
        # consistency while the target is simply behind.
        with closing(connect(source.path)) as src,transaction(src,write=False),closing(connect(self.path)) as target,transaction(target,write=False):
            high=src.execute('SELECT coalesce(max(seq),0) FROM outbox').fetchone()[0]
            sid=src.execute('SELECT id FROM identity').fetchone()[0]
            cp=target.execute('SELECT * FROM checkpoint').fetchone()
            if not cp or cp['source_id']!=sid or cp['seq']!=high:return dict(status='not_comparable',source_highwater=high,checkpoint=cp['seq'] if cp else None)
            expected=[tuple(r) for r in src.execute('SELECT * FROM orders ORDER BY order_id')]
            actual=[tuple(r) for r in target.execute('SELECT * FROM orders ORDER BY order_id')]
            versions=[tuple(r) for r in src.execute('SELECT * FROM versions ORDER BY order_id')]==[tuple(r) for r in target.execute('SELECT * FROM versions ORDER BY order_id')]
            return dict(status='matched' if expected==actual and versions else 'mismatch',source_highwater=high,checkpoint=high,source_rows=len(expected),replica_rows=len(actual),tombstones_checked=True)
