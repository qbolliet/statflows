"""Integration tests — ``s3fs`` backend against a ``moto`` HTTP server.

``mock_aws`` does not intercept ``aiobotocore`` (used by ``s3fs``): a real local
server is required.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator
from typing import Any

import pytest

from statflows.storage.json import Loader, Saver

pytest.importorskip("s3fs", reason="requires the 's3' extra")


@pytest.fixture(scope="module")
def s3_url() -> Iterator[str]:
    """Start a local ``moto`` server and yield its URL."""
    server_module = pytest.importorskip("moto.server")
    logging.getLogger("werkzeug").setLevel(logging.ERROR)
    server = server_module.ThreadedMotoServer(
        ip_address="127.0.0.1", port=0, verbose=False
    )
    server.start()
    host, port = server.get_host_and_port()
    yield f"http://{host}:{port}"
    server.stop()


@pytest.fixture
def client(aws_env: None, s3_url: str) -> Any:
    """Raw boto3 client on an emptied server, with the test bucket created."""
    import boto3
    import requests

    requests.post(f"{s3_url}/moto-api/reset", timeout=10)
    raw = boto3.client("s3", endpoint_url=s3_url, region_name="us-east-1")
    raw.create_bucket(Bucket="test-bucket")
    return raw


@pytest.fixture
def loader(client: Any, s3_url: str) -> Loader:
    return Loader(s3_package="s3fs").connect(endpoint_url=s3_url)


@pytest.fixture
def saver(client: Any, s3_url: str) -> Saver:
    return Saver(s3_package="s3fs").connect(endpoint_url=s3_url)


def test_roundtrip_written_in_utf8(client: Any, loader: Loader, saver: Saver) -> None:
    payload = {"pays": "Suède"}

    saver.save("reg/a.json", payload, bucket="test-bucket", ensure_ascii=False)

    body = client.get_object(Bucket="test-bucket", Key="reg/a.json")["Body"].read()
    assert body.decode("utf-8") == '{"pays": "Suède"}'
    assert loader.load("reg/a.json", bucket="test-bucket") == payload


def test_missing_key(loader: Loader) -> None:
    assert loader.load("absent.json", bucket="test-bucket", missing_ok=True) is None
    with pytest.raises(FileNotFoundError):
        loader.load("absent.json", bucket="test-bucket")


def test_external_writes_are_visible(client: Any, loader: Loader) -> None:
    client.put_object(Bucket="test-bucket", Key="reg/a.json", Body=b"1")
    assert loader.list_json("reg", bucket="test-bucket") == ["reg/a.json"]
    assert loader.load("reg/a.json", bucket="test-bucket") == 1

    client.put_object(Bucket="test-bucket", Key="reg/a.json", Body=b'{"v": 2}')
    client.put_object(Bucket="test-bucket", Key="reg/b.json", Body=b"3")

    assert loader.list_json("reg", bucket="test-bucket") == [
        "reg/a.json",
        "reg/b.json",
    ]
    assert loader.load("reg/a.json", bucket="test-bucket") == {"v": 2}
    assert loader.load("reg/b.json", bucket="test-bucket") == 3


def test_explicit_credentials_are_forwarded(s3_url: str) -> None:
    connection = Loader(s3_package="s3fs").connect(
        endpoint_url=s3_url,
        aws_access_key_id="key",
        aws_secret_access_key="secret",
        aws_session_token="token",
    )

    assert (connection.s3.key, connection.s3.secret, connection.s3.token) == (
        "key",
        "secret",
        "token",
    )
