import os

os.environ.setdefault('AWS_ACCESS_KEY_ID', 'test')
os.environ.setdefault('AWS_SECRET_ACCESS_KEY', 'test')
os.environ.setdefault('AWS_EC2_METADATA_DISABLED', 'true')

try:
    from unittest.mock import MagicMock
except:
    from mock import MagicMock

import pytest
import boto3


@pytest.fixture
def boto_client(monkeypatch):
    """Create a fake boto client."""
    monkeypatch.setenv('AWS_ACCESS_KEY_ID', 'test')
    monkeypatch.setenv('AWS_SECRET_ACCESS_KEY', 'test')
    return MagicMock(spec=boto3.client('swf', region_name='us-east-1'))
