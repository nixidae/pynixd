"""The login of a rented machine to the catalog of its pool, and the option that names it. ``pynixd/store/catalog_login.py``."""

from __future__ import annotations

import datetime
import getpass
import socket
import ssl
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qs, urlsplit

import botocore.session
import psycopg
import pytest
from botocore.credentials import Credentials
from botocore.exceptions import CredentialRetrievalError
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID
from psycopg.conninfo import conninfo_to_dict
from pydantic import ValidationError

from pynixd.config import ImpureCacheBucketSpec, PoolCatalogSpec, ProvisioningPoolSettings
from pynixd.store.catalog_login import AWS_ROOTS, auth_token, login
from pynixd_store.database import DatabaseError
from pynixd_store.shared_catalog import SharedCatalog
from tests._conftest.postgres import running_cluster

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

pytestmark = pytest.mark.anyio

HOST = "pool.cluster-abc.eu-north-1.rds.amazonaws.com"
CATALOG: Mapping[str, object] = {"host": HOST, "database": "pynixd", "user": "pool@one", "capacity": "200GB"}
BUCKET: Mapping[str, object] = {"url": "s3://cache/pool?region=eu-north-1", "publish_from": 1000}
KEYS = Credentials("AKIDEXAMPLE", "a-secret-key", "a-session-token")


def _spec(**changes: object) -> PoolCatalogSpec:
    return PoolCatalogSpec.model_validate({**CATALOG, **changes})


def _token(text: str) -> tuple[str, dict[str, list[str]]]:
    parts = urlsplit(f"https://{text}")
    return f"{parts.netloc}{parts.path}", parse_qs(parts.query)


def test_the_token_is_the_one_of_aws(monkeypatch: pytest.MonkeyPatch) -> None:
    """botocore's own ``generate_db_auth_token``. The clock can turn over between the two, so it tries again."""
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    session = botocore.session.Session()
    session.set_credentials(KEYS.access_key, KEYS.secret_key, KEYS.token)
    rds = session.create_client("rds", region_name="eu-north-1")
    for _ in range(5):
        ours = _token(auth_token(KEYS, _spec(port=6000), "eu-north-1"))
        theirs = _token(rds.generate_db_auth_token(HOST, 6000, "pool@one"))
        if ours[1]["X-Amz-Date"] == theirs[1]["X-Amz-Date"]:
            break
    assert ours == theirs
    assert ours[1]["X-Amz-Expires"] == ["900"]


async def test_each_connection_gets_a_token_of_its_own_and_checks_the_server() -> None:
    """The credentials of a role change, and a token opens a connection for 15 minutes only."""
    held = [KEYS]
    ask = login(_spec(), "eu-north-1", lambda: held[-1])
    first: dict[str, Any] = conninfo_to_dict(await ask())
    assert {name: value for name, value in first.items() if name != "password"} == {
        "host": HOST,
        "port": "5432",
        "dbname": "pynixd",
        "user": "pool@one",
        "sslmode": "verify-full",
        "sslrootcert": str(AWS_ROOTS),
    }
    held.append(Credentials("AKIDSECOND", "another-key", "another-token"))
    second = conninfo_to_dict(await ask())
    assert "AKIDEXAMPLE" in str(first["password"])
    assert "AKIDSECOND" in str(second["password"])


async def test_a_machine_without_credentials_says_so() -> None:
    with pytest.raises(DatabaseError, match="no AWS credentials"):
        await login(_spec(), "eu-north-1", lambda: None)()


async def test_credentials_that_cannot_be_renewed_are_no_crash() -> None:
    def ended() -> Any:
        raise CredentialRetrievalError(provider="iam-role", error_msg="no answer")

    held: Any = SimpleNamespace(get_frozen_credentials=ended)
    with pytest.raises(DatabaseError, match="no answer"):
        await login(_spec(), "eu-north-1", lambda: held)()


def test_the_roots_of_aws_are_there() -> None:
    context = ssl.create_default_context(cafile=str(AWS_ROOTS))
    names = {str(value) for one in context.get_ca_certs() for part in one["subject"] for _, value in part}  # type: ignore[union-attr,misc]  # the stubs say str or tuple
    assert "Amazon RDS eu-north-1 Root CA RSA2048 G1" in names


def _certificate(directory: Path, name: str) -> tuple[Path, Path]:
    """A certificate for host *name* that signs itself, and its key."""
    key = ec.generate_private_key(ec.SECP256R1())
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, name)])
    now = datetime.datetime.now(datetime.UTC)
    certificate = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(days=1))
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(x509.SubjectAlternativeName([x509.DNSName(name)]), critical=False)
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(key, hashes.SHA256())
    )
    held, secret = directory / f"{name}.pem", directory / f"{name}.key"
    held.write_bytes(certificate.public_bytes(serialization.Encoding.PEM))
    secret.write_bytes(
        key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
    )
    secret.chmod(0o600)
    return held, secret


async def test_the_login_works_over_tls_and_only_to_the_right_server(tmp_path: Path) -> None:
    """The server takes any password here: that AWS takes the token is for a test with AWS."""
    held, secret = _certificate(tmp_path, "localhost")
    with socket.socket() as free:
        free.bind(("127.0.0.1", 0))
        port = free.getsockname()[1]
    tls = ("listen_addresses=127.0.0.1", "ssl=on", f"ssl_cert_file={held}", f"ssl_key_file={secret}")
    async with running_cluster(*tls, port=port) as cluster:
        user = getpass.getuser()

        async def ask(host: str = "localhost", roots: Path = held) -> str:
            spec = _spec(host=host, port=port, database="postgres", user=user)
            return await login(spec, "eu-north-1", lambda: KEYS, roots=roots)()

        async with await psycopg.AsyncConnection.connect(await ask()) as conn:
            found = await conn.execute("SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()")
            assert await found.fetchone() == (True,)
        async with SharedCatalog(ask) as catalog:
            assert await catalog.size() == 0
        for wrong in (ask(roots=AWS_ROOTS), ask(host="127.0.0.1")):
            with pytest.raises(psycopg.OperationalError, match="certificate"):
                await psycopg.AsyncConnection.connect(await wrong)
        assert cluster.port == port


def test_the_option() -> None:
    bucket = ImpureCacheBucketSpec.model_validate({**BUCKET, "catalog": CATALOG})
    assert bucket.catalog is not None
    assert (int(bucket.catalog.capacity), bucket.catalog.keep_days) == (200_000_000_000, 3)
    assert bucket.region == "eu-north-1"
    assert (bucket.store().key, bucket.results().key) == ("pool/store", "pool/results")
    # It travels to the machine as JSON.
    assert ImpureCacheBucketSpec.model_validate_json(bucket.model_dump_json()) == bucket


@pytest.mark.parametrize(
    ("bucket", "catalog", "why"),
    [
        ({"publish_from": None}, {}, "catalog needs publish_from"),
        ({"url": "s3://cache/pool?region=eu-west-1"}, {}, "in eu-north-1 and the bucket in eu-west-1"),
        ({"url": "s3://cache/pool"}, {}, "eu-north-1 and the bucket in us-east-1"),
        ({}, {"keep_days": 1}, "greater than or equal to 2"),
        ({}, {"capacity": 0}, "greater than 0"),
        ({}, {"password": "x"}, "Extra inputs are not permitted"),
        ({}, {"host": HOST.replace("cluster-", "cluster-ro-")}, "only reads"),
    ],
)
def test_a_wrong_option_is_refused(bucket: dict[str, object], catalog: dict[str, object], why: str) -> None:
    with pytest.raises(ValidationError, match=why):
        ImpureCacheBucketSpec.model_validate({**BUCKET, **bucket, "catalog": {**CATALOG, **catalog}})


def test_another_server_can_be_anywhere() -> None:
    assert ImpureCacheBucketSpec.model_validate({**BUCKET, "catalog": {**CATALOG, "host": "db.example.org"}}).catalog


def test_a_pool_with_a_catalog_needs_time_after_its_builds() -> None:
    plugin = {"kind": "impure-cache", "bucket": {**BUCKET, "catalog": CATALOG}}
    pool = {"name": "big", "template": "big", "systems": ["x86_64-linux"], "derivation_plugins": [plugin]}
    assert ProvisioningPoolSettings.model_validate(pool).housekeeping_seconds == 600
    with pytest.raises(ValidationError, match="needs housekeeping_seconds"):
        ProvisioningPoolSettings.model_validate({**pool, "housekeeping_seconds": 0})
