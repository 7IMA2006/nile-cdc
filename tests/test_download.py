import hashlib
import io
import pytest
from nile_cdc import download
from nile_cdc.core import ContractError


def test_verified_download_and_skip(tmp_path,monkeypatch):
    raw=b'reviewed fixture bytes';pin=hashlib.sha256(raw).hexdigest()
    monkeypatch.setattr(download,'SOURCE_SHA256',pin)
    monkeypatch.setattr(download.urllib.request,'urlopen',lambda *a,**kw:io.BytesIO(raw))
    path=tmp_path/'data.csv'
    assert download.download(path)==path
    def unexpected(*a,**kw):raise AssertionError('must not redownload')
    monkeypatch.setattr(download.urllib.request,'urlopen',unexpected)
    assert download.download(path)==path and path.read_bytes()==raw


def test_bad_download_not_published_and_temp_cleaned(tmp_path,monkeypatch):
    monkeypatch.setattr(download.urllib.request,'urlopen',lambda *a,**kw:io.BytesIO(b'bad'))
    with pytest.raises(ContractError):download.download(tmp_path/'data.csv')
    assert list(tmp_path.iterdir())==[]


def test_existing_wrong_file_not_overwritten(tmp_path):
    path=tmp_path/'data.csv';path.write_bytes(b'wrong')
    with pytest.raises(ContractError):download.download(path)
    assert path.read_bytes()==b'wrong'
