import sqlite3
import pytest
from nile_cdc.core import Source,Replica,Divergence,ContractError
from nile_cdc.operations import backup,status


def test_backup_restored_replica_catches_up_and_source_restore_detected(tmp_path):
    s=Source(tmp_path/'s.db');r=Replica(tmp_path/'r.db')
    s.mutate('a',amount_cents=1,status='paid',key='a');r.replicate(s)
    backup(s.path,tmp_path/'source-backup.db')
    backup(r.path,tmp_path/'replica-backup.db')
    s.mutate('b',amount_cents=2,status='paid',key='b');r.replicate(s)
    restored=Replica(tmp_path/'replica-backup.db')
    assert restored.replicate(s)['applied']==1
    assert restored.reconcile(s)['status']=='matched'
    with pytest.raises(Divergence):r.replicate(Source(tmp_path/'source-backup.db'))


def test_backup_protects_destination_and_permissions(tmp_path):
    s=Source(tmp_path/'s.db');dest=tmp_path/'backup.db'
    result=backup(s.path,dest)
    assert dest.stat().st_mode&0o777==0o600 and result['role']=='source'
    before=dest.read_bytes()
    with pytest.raises(FileExistsError):backup(s.path,dest)
    assert dest.read_bytes()==before
    with pytest.raises(ContractError):backup(s.path,s.path)


def test_status_read_does_not_create_missing_database(tmp_path):
    missing=tmp_path/'missing.db'
    with pytest.raises(FileNotFoundError):status(missing,tmp_path/'other')
    assert not missing.exists()


def test_status_lag_and_identity(tmp_path):
    s=Source(tmp_path/'s.db');r=Replica(tmp_path/'r.db')
    s.mutate('a',amount_cents=1,status='paid',key='a')
    assert status(s.path,r.path)['lag_events']==1
    r.replicate(s)
    assert status(s.path,r.path)['lag_events']==0
    other=Source(tmp_path/'other.db')
    result=status(other.path,r.path)
    assert not result['source_identity_matches'] and result['lag_events'] is None


def test_backup_timeout_deletes_partial(tmp_path):
    s=Source(tmp_path/'s.db');locker=sqlite3.connect(s.path)
    locker.execute('PRAGMA journal_mode=DELETE');locker.execute('BEGIN EXCLUSIVE')
    # schema read itself can be blocked before copy begins, so normal SQLite
    # read timeout also applies. Don't claim a hard real-time backup deadline.
    try:
        with pytest.raises((sqlite3.OperationalError,TimeoutError)):backup(s.path,tmp_path/'copy.db',max_seconds=.01)
        assert not (tmp_path/'copy.db').exists()
    finally:locker.rollback();locker.close()
