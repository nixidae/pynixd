"""The login of a rented machine to the catalog of its pool: a token of its role in AWS, in place of a password.

A token opens a connection for 15 minutes, so each connection signs its own. ``docs/design/shared-pool-store.md``, "The writer on the machine".
"""

from __future__ import annotations

from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Final
from urllib.parse import urlencode

import anyio.to_thread
from botocore.auth import SigV4QueryAuth
from botocore.awsrequest import AWSRequest
from botocore.exceptions import BotoCoreError, ClientError

from pynixd_store.database import DatabaseError
from pynixd_store.shared_catalog import conninfo_of

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from botocore.credentials import Credentials

    from ..config import PoolCatalogSpec

AWS_ROOTS: Final = Path(__file__).with_name("rds-global-bundle.pem")
"""The certificates that sign those of AWS's databases, from https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem on
2026-12-31. No system trusts them. The first one ends in 2061."""
TOKEN_SECONDS: Final = 900


def auth_token(credentials: Credentials, spec: PoolCatalogSpec, region: str) -> str:
    """What ``aws rds generate-db-auth-token`` prints. It blocks: credentials of a role may have to be renewed."""
    query = urlencode({"Action": "connect", "DBUser": spec.user})
    request = AWSRequest(method="GET", url=f"https://{spec.host}:{spec.port}/?{query}")
    SigV4QueryAuth(credentials.get_frozen_credentials(), "rds-db", region, expires=TOKEN_SECONDS).add_auth(request)
    return str(request.url).removeprefix("https://")


def login(
    spec: PoolCatalogSpec, region: str, credentials: Callable[[], Credentials | None], *, roots: Path = AWS_ROOTS
) -> Callable[[], Awaitable[str]]:
    """What :class:`~pynixd_store.shared_catalog.SharedCatalog` asks before each connection. *credentials* are those of the bucket."""

    async def conninfo() -> str:
        held = credentials()
        if held is None:
            raise DatabaseError("this machine has no AWS credentials to log in with")
        try:
            token = await anyio.to_thread.run_sync(partial(auth_token, held, spec, region), abandon_on_cancel=True)
        except (BotoCoreError, ClientError) as error:
            raise DatabaseError(f"no login from the AWS credentials of this machine: {error}") from error
        return conninfo_of(
            host=spec.host,
            port=spec.port,
            dbname=spec.database,
            user=spec.user,
            password=token,
            sslmode="verify-full",
            sslrootcert=str(roots),
        )

    return conninfo
