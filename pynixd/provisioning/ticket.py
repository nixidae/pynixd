"""What a provisioner hands a builder it launches, as the machine's user data, and at registration. nixidae/nixidae#1198.

A provider whose user data is public seals the ticket: a GitHub Actions
``workflow_dispatch`` input shows on the run's page (nixidae/nixidae#1473).
"""

from __future__ import annotations

import base64
import binascii
from typing import Any, Final

import nacl.exceptions
import nacl.utils
from nacl.bindings import (
    crypto_aead_xchacha20poly1305_ietf_ABYTES,
    crypto_aead_xchacha20poly1305_ietf_decrypt,
    crypto_aead_xchacha20poly1305_ietf_encrypt,
    crypto_aead_xchacha20poly1305_ietf_KEYBYTES,
    crypto_aead_xchacha20poly1305_ietf_NPUBBYTES,
)
from pydantic import BaseModel, ConfigDict, SerializerFunctionWrapHandler, model_serializer

SEALED_PREFIX: Final = "pynixd-ticket-v1:"
LEASE_COMMAND: Final = "pynixd-lease"
"""The command the acceptor runs on the builder with a :class:`Lease` as its input."""
KEY_BYTES: Final = crypto_aead_xchacha20poly1305_ietf_KEYBYTES
_NONCE_BYTES: Final = crypto_aead_xchacha20poly1305_ietf_NPUBBYTES
_TAG_BYTES: Final = crypto_aead_xchacha20poly1305_ietf_ABYTES
_SENT_WHEN_ON: Final = ("deferred_optimise", "enforce_sandbox", "only_no_chroot")
"""The fields of a :class:`JoinTicket` that an off value leaves out of its JSON."""


class JoinTicket(BaseModel):
    """The builder reads this at each dial (:attr:`ReverseInitiatorSettings.join_ticket`)."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    token: str
    """Admits one registration; the acceptor stores only its SHA-256."""
    acceptor_host: str | None = None
    acceptor_port: int | None = None
    controller_key: str | None = None
    """The acceptor's public key, OpenSSH format. The builder serves only it,
    so the token goes to no other party that answers the dial."""
    system_features: list[str] = []
    """The pool's features. A machine set up from the ticket, such as a cloud
    image, declares them; the builder's pynixd does not read them."""
    max_jobs: int | None = None
    """The pool's slots, for the same machine set-up."""
    derivation_plugins: list[dict[str, Any]] = []  # Any: `DerivationPluginSpec`'s JSON, which the installer passes on
    """The pool's plugins, for the same machine set-up: the builder's store loads them. The ticket keeps them as
    JSON, so that this module stays free of pynixd's configuration and the installer of pydantic models."""
    deferred_optimise: bool = False
    """The pool's :attr:`ProvisioningPoolSettings.deferred_optimise`: the installer reads it from the ticket file and
    sets the builder's store. The controller sends it only when on."""
    enforce_sandbox: bool = False
    """The controller's own :attr:`LocalSocketStoreSpec.enforce_sandbox <pynixd.config.LocalSocketStoreSpec.enforce_sandbox>`:
    the installer sets the builder's store. Sent only when on. A builder that does not know the field then refuses the
    ticket and never registers, which is right: it could not keep the rule."""
    only_no_chroot: bool = False
    """The pool's :attr:`ProvisioningPoolSettings.allow_no_chroot`: the installer sets the builder's store
    (:attr:`LocalSocketStoreSpec.only_no_chroot`). Sent only when on, and refused by an older builder, as
    :attr:`enforce_sandbox`."""

    @model_serializer(mode="wrap")
    def _leave_out_what_is_off(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:  # Any: JSON
        """A builder older than a field forbids it as an unknown key, and one that does not use it needs no newer
        builder. Not ``exclude_defaults``: the EC2 bootstrap reads ``system_features`` even when it is empty."""
        data = handler(self)
        return {name: value for name, value in data.items() if value or name not in _SENT_WHEN_ON}


class Lease(BaseModel):
    """What the controller tells a builder it admitted by token: ``pynixd-lease``, at registration.

    The builder writes it to :attr:`ReverseInitiatorSettings.idle_lease`, and its idle
    guard then ends the machine shortly after the controller would.
    """

    # A newer controller may send more; an older builder keeps what it knows.
    model_config = ConfigDict(extra="ignore", frozen=True)

    idle_seconds: float
    """How long the controller lets this builder idle before it ends it."""
    boot_seconds: float
    """What the controller measured from launch to registration."""
    housekeeping_seconds: float | None = None
    """How long after its last build the controller waits for the machine's housekeeping (:mod:`pynixd.housekeeping`).
    ``None``: not at all, as an older controller says it, and the machine uploads before it answers a build."""
    end_notice: str | None = None
    """Where the machine finds the notice of its end: ``ec2`` for the metadata service of EC2 (:mod:`pynixd.end_notice`).
    A builder ignores a word that it does not know, and so does not look."""


class SealError(ValueError):
    """A sealed ticket that does not open: a wrong key, another context, or a changed text."""


def ticket_key(text: str) -> bytes:
    """The shared key from its text form: base64 of :data:`KEY_BYTES` random bytes, as a secret store holds it."""
    try:
        key = base64.b64decode(text.strip(), validate=True)
    except binascii.Error as error:
        raise SealError(f"the ticket key is not base64: {error}") from None
    if len(key) != KEY_BYTES:
        raise SealError(f"the ticket key holds {len(key)} bytes, not {KEY_BYTES}")
    return key


def seal(ticket: str, key: bytes, context: str) -> str:
    """*ticket* encrypted under *key* with XChaCha20-Poly1305, bound to *context*.

    The context is public: the launch's tags. A sealed ticket opens only with the same context, so
    one launch's ticket cannot be replayed in another launch's run.
    """
    nonce = nacl.utils.random(_NONCE_BYTES)
    sealed = crypto_aead_xchacha20poly1305_ietf_encrypt(ticket.encode(), context.encode(), nonce, key)
    return SEALED_PREFIX + base64.urlsafe_b64encode(nonce + sealed).decode()


def unseal(sealed: str, key: bytes, context: str) -> str:
    if not sealed.startswith(SEALED_PREFIX):
        raise SealError(f"a sealed ticket starts with {SEALED_PREFIX!r}")
    try:
        raw = base64.urlsafe_b64decode(sealed.removeprefix(SEALED_PREFIX))
    except binascii.Error as error:
        raise SealError(f"the sealed ticket is not base64: {error}") from None
    if len(raw) < _NONCE_BYTES + _TAG_BYTES:
        raise SealError("the sealed ticket is too short")
    nonce, body = raw[:_NONCE_BYTES], raw[_NONCE_BYTES:]
    try:
        plain = crypto_aead_xchacha20poly1305_ietf_decrypt(body, context.encode(), nonce, key)
    except nacl.exceptions.CryptoError:
        raise SealError("the sealed ticket does not open with this key and context") from None
    return plain.decode()
