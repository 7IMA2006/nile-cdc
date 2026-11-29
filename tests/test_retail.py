import csv
from contextlib import closing
import pytest
from nile_cdc.retail import aggregate,run,FIELDS
from nile_cdc.core import ContractError,connect


def fixture(path):
    fields=['InvoiceNo','StockCode','Description','Quantity','InvoiceDate','UnitPrice','CustomerID','Country']
    rows=[['1','x','demo',2,'12/1/2010 8:26','1.25','','UK'],['1','x','demo',1,'12/1/2010 8:26','.50','','UK'],['C2','x','demo',-1,'12/1/2010 8:26','1.00','','UK'],['3','x','demo',1,'12/1/2010 8:26','NaN','','UK'],['4','x','demo',-1,'12/1/2010 8:26','1','','UK']]
    with path.open('w',newline='') as f:w=csv.writer(f);w.writerow(fields);w.writerows(rows)


def test_decimal_aggregation_and_quarantine(tmp_path):
    path=tmp_path/'r.csv';fixture(path);records,q=aggregate(path)
    assert records==[dict(order_id='retail:1',amount_cents=300,status='paid'),dict(order_id='retail:C2',amount_cents=100,status='cancelled')]
    assert q['raw_lines']==q['accepted_lines']+q['quarantined_lines']==5
    with pytest.raises(ContractError):aggregate(path,'bad')


def test_retail_pipeline_restart_is_replay_safe(tmp_path):
    path=tmp_path/'r.csv';fixture(path)
    first=run(path,tmp_path/'s.db',tmp_path/'r.db',batch_size=1)
    again=run(path,tmp_path/'s.db',tmp_path/'r.db',batch_size=1)
    assert first['applied_this_run']==2 and again['applied_this_run']==0
    assert first['analytics']['paid_minus_cancelled_pence']==200
    assert first['reconciliation']==again['reconciliation']


def test_foreign_workload_and_same_path_rejected(tmp_path):
    from nile_cdc.core import Source
    path=tmp_path/'r.csv';fixture(path)
    s=Source(tmp_path/'s.db');s.mutate('x',amount_cents=1,status='paid',key='foreign')
    with pytest.raises(ContractError):run(path,s.path,tmp_path/'r.db')
    with pytest.raises(ContractError):run(path,s.path,s.path)


def test_invalid_batch_fails_before_creating_databases(tmp_path):
    path=tmp_path/'r.csv';fixture(path)
    with pytest.raises(ContractError):run(path,tmp_path/'s.db',tmp_path/'r.db',batch_size=0)
    assert not (tmp_path/'s.db').exists()
