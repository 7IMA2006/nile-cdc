"""Replay a static CC-BY-4.0 retail dataset, NOT an observed CDC log."""
import argparse
from collections import Counter
from contextlib import closing
import csv
from datetime import datetime
from decimal import Decimal,InvalidOperation,ROUND_HALF_EVEN
import hashlib
import json
from pathlib import Path
import platform
import time
from .core import Source,Replica,ContractError,connect

DATA_URL='https://archive.ics.uci.edu/static/public/352/data.csv'
SOURCE_SHA256='a2f79bbdd4463df6db8a3f5a50b9c980ae8f645a370bf5e2c0d6097f9e817b05'
FIELDS={'InvoiceNo','StockCode','Description','Quantity','InvoiceDate','UnitPrice','CustomerID','Country'}


def file_sha(path):
    h=hashlib.sha256()
    with open(path,'rb') as f:
        for block in iter(lambda:f.read(1<<20),b''):h.update(block)
    return h.hexdigest()


def aggregate(path,expected_sha=None):
    """One deterministic invoice snapshot; raw lines retained only in input."""
    digest=file_sha(path)
    if expected_sha and digest!=expected_sha:raise ContractError('input checksum mismatch')
    invoices={};reasons=Counter();raw=0;accepted=0
    with open(path,encoding='utf-8-sig',newline='') as f:
        reader=csv.DictReader(f)
        if set(reader.fieldnames or [])!=FIELDS:raise ContractError('unexpected retail CSV schema')
        for row in reader:
            raw+=1
            invoice=row['InvoiceNo'].strip();reason=None
            try:
                quantity=Decimal(row['Quantity']);price=Decimal(row['UnitPrice'])
                if not quantity.is_finite() or quantity!=quantity.to_integral_value() or quantity==0 or abs(quantity)>1_000_000:reason='invalid_quantity'
                elif not price.is_finite() or price<=0 or price>1_000_000:reason='invalid_price'
                elif not invoice or len(invoice)>80:reason='invalid_invoice'
                elif invoice.upper().startswith('C') and quantity>0:reason='cancellation_positive_quantity'
                elif not invoice.upper().startswith('C') and quantity<0:reason='negative_non_cancellation'
                date=datetime.strptime(row['InvoiceDate'],'%m/%d/%Y %H:%M')
            except (InvalidOperation,ValueError,TypeError):reason='invalid_numeric_or_date'
            if reason:
                reasons[reason]+=1;continue
            line=abs(quantity*price)
            current=invoices.setdefault(invoice,dict(gross=Decimal(0),first=date.isoformat(),last=date.isoformat(),lines=0))
            current['gross']+=line;current['lines']+=1
            current['first']=min(current['first'],date.isoformat());current['last']=max(current['last'],date.isoformat())
            accepted+=1
    records=[];overflow=0
    for invoice,info in sorted(invoices.items()):
        # Aggregate exact source decimal products, then round invoice to pennies.
        amount=int((info['gross']*100).quantize(Decimal(1),rounding=ROUND_HALF_EVEN))
        if not 0<amount<=10**12:overflow+=1;continue
        records.append(dict(order_id='retail:'+invoice,amount_cents=amount,status='cancelled' if invoice.upper().startswith('C') else 'paid'))
    return records,dict(input_sha256=digest,raw_lines=raw,accepted_lines=accepted,quarantined_lines=sum(reasons.values()),quarantine_reasons=dict(sorted(reasons.items())),invoices=len(records),out_of_range_invoices=overflow)


def analytics(path):
    with closing(connect(path)) as c:
        rows=c.execute('SELECT status,count(*),sum(amount_cents) FROM orders GROUP BY status ORDER BY status').fetchall()
    states={r[0]:dict(invoices=r[1],amount_pence=r[2]) for r in rows}
    paid=states.get('paid',{}).get('amount_pence',0);cancelled=states.get('cancelled',{}).get('amount_pence',0)
    return dict(states=states,paid_minus_cancelled_pence=paid-cancelled)


def run(csv_path,source_path,replica_path,*,expected_sha=None,batch_size=1000,report_path=None):
    if type(batch_size) is not int or not 1<=batch_size<=10000:raise ContractError('batch_size must be 1..10000')
    if Path(source_path).resolve()==Path(replica_path).resolve():raise ContractError('source/replica must differ')
    started=time.monotonic();records,quality=aggregate(csv_path,expected_sha);aggregation_seconds=time.monotonic()-started
    s=Source(source_path);r=Replica(replica_path)
    prefix='retail:'+quality['input_sha256']+':'
    # Do not silently mix a different dataset/demo into this workload's databases.
    with closing(connect(s.path)) as c:
        keys=c.execute('SELECT key FROM requests').fetchall()
        if any(not row[0].startswith(prefix) for row in keys):raise ContractError('source contains another workload; choose fresh pair')
    start=time.monotonic()
    for record in records:s.mutate(**record,key=prefix+record['order_id'])
    ingest_seconds=time.monotonic()-start
    start=time.monotonic();applied=0;batches=0
    while True:
        state=r.replicate(s,batch_size);applied+=state['applied'];batches+=1
        if not state['lag_events']:break
    replicate_seconds=time.monotonic()-start
    reconciliation=r.reconcile(s);summary=analytics(r.path)
    source_summary=analytics(s.path)
    if reconciliation['status']!='matched' or summary!=source_summary:raise RuntimeError('end-to-end reconciliation failed')
    report=dict(scope='real static invoice replay through local outbox, not original CDC events or capacity benchmark',dataset=quality,reconciliation=reconciliation,analytics=summary,applied_this_run=applied,batches_this_run=batches,batch_size=batch_size,
                timing_seconds=dict(aggregate=round(aggregation_seconds,3),ingest=round(ingest_seconds,3),replicate=round(replicate_seconds,3),total=round(time.monotonic()-started,3)),
                environment=dict(python=platform.python_version(),sqlite=__import__('sqlite3').sqlite_version,platform=platform.platform()),
                attribution='Chen, D. (2015). Online Retail. UCI Machine Learning Repository. DOI 10.24432/C5BW33. CC BY 4.0; invoice aggregation/filtering/rounding adapted here.')
    if report_path:
        # Report is derived evidence, never the checkpoint or source of truth.
        Path(report_path).write_text(json.dumps(report,indent=2)+'\n')
    return report

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    for key in ['csv','source','replica','report']:p.add_argument('--'+key,required=True)
    p.add_argument('--expected-sha256',default=SOURCE_SHA256);p.add_argument('--batch-size',type=int,default=1000)
    a=p.parse_args();print(json.dumps(run(a.csv,a.source,a.replica,expected_sha=a.expected_sha256,batch_size=a.batch_size,report_path=a.report),indent=2))
