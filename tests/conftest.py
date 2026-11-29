import pytest
from nile_cdc.core import Source,Replica
@pytest.fixture
def pair(tmp_path):return Source(tmp_path/'source.db'),Replica(tmp_path/'replica.db')
