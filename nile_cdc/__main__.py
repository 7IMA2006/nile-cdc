"""Explicit local CLI. No remote database credentials or services required."""
import argparse
import json
from .core import Source,Replica


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--source',required=True);p.add_argument('--replica',required=True)
    sub=p.add_subparsers(dest='command',required=True)
    write=sub.add_parser('upsert');write.add_argument('order_id');write.add_argument('--amount-cents',type=int,required=True);write.add_argument('--status',choices=['new','paid','cancelled'],required=True);write.add_argument('--key',required=True)
    delete=sub.add_parser('delete');delete.add_argument('order_id');delete.add_argument('--key',required=True)
    replicate=sub.add_parser('replicate');replicate.add_argument('--batch-size',type=int,default=100)
    sub.add_parser('reconcile')
    args=p.parse_args()
    from pathlib import Path
    if Path(args.source).resolve()==Path(args.replica).resolve():p.error('source and replica paths must differ')
    s=Source(args.source);r=Replica(args.replica)
    if args.command=='upsert':result={'seq':s.mutate(args.order_id,amount_cents=args.amount_cents,status=args.status,key=args.key)}
    elif args.command=='delete':result={'seq':s.mutate(args.order_id,delete=True,key=args.key)}
    elif args.command=='replicate':result=r.replicate(s,args.batch_size)
    else:
        result=r.reconcile(s)
        print(json.dumps(result,sort_keys=True));return 0 if result['status']=='matched' else 2
    print(json.dumps(result,sort_keys=True));return 0

if __name__=='__main__':raise SystemExit(main())
