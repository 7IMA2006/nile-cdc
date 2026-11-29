"""Fetch the pinned primary UCI CSV, never overwrite existing unverified bytes."""
import argparse
import os
from pathlib import Path
import tempfile
import urllib.request
from .retail import DATA_URL,SOURCE_SHA256,file_sha
from .core import ContractError


def download(destination):
    dest=Path(destination)
    if dest.exists():
        if file_sha(dest)!=SOURCE_SHA256:raise ContractError('existing file does not match pinned source')
        return dest
    dest.parent.mkdir(parents=True,exist_ok=True)
    fd,tmp=tempfile.mkstemp(prefix='.uci-',dir=dest.parent);os.close(fd)
    try:
        with urllib.request.urlopen(DATA_URL,timeout=60) as response,open(tmp,'wb') as out:
            total=0
            while block:=response.read(1<<20):
                total+=len(block)
                if total>60_000_000:raise ContractError('source exceeds download size cap')
                out.write(block)
        if file_sha(tmp)!=SOURCE_SHA256:raise ContractError('download differs from reviewed source pin')
        # Hard-link publishes without clobber if another local task created dest.
        os.link(tmp,dest)
    finally:Path(tmp).unlink(missing_ok=True)
    return dest

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('destination');a=p.parse_args();print(download(a.destination))
