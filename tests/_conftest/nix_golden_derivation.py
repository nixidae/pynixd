"""Nix's derivation JSON (version 4) as pynixd's `Derivation`, for the golden files of `libstore-tests/derivation`.

pynixd has no codec for this JSON. It is the expected value of an ATerm case: written by Nix apart from the
`.drv` beside it, so a parse and an unparse that share a mistake still fail. nixidae/nixidae#1693.
"""

from __future__ import annotations

import base64
import json
from typing import TYPE_CHECKING, Any

from nix_daemon_protocol.basic_derivation import BasicDerivation
from nix_daemon_protocol.derivation_output import DerivationOutput
from pynixd_store.content_address import content_addressed_path, fixed_output_address
from pynixd_store.drv_hash import output_path_name
from pynixd_store.drv_parser import ChildMapNode, Derivation
from pynixd_store.store_path import DrvOutput, StorePath

if TYPE_CHECKING:
    from pathlib import Path

METHOD_PREFIX = {"nar": "r:", "flat": "", "text": "text:"}
"""`ContentAddressMethod::renderPrefix` (`content-address.cc`): the method as the ATerm's hash algorithm says it."""


def sri_to_hex(sri: str) -> tuple[str, str]:
    """`sha256-<base64>` as `(sha256, <base16>)`."""
    algo, digest = sri.split("-", 1)
    return algo, base64.b64decode(digest).hex()


# Any: the JSON of one output, whose keys depend on its kind.
def output(drv_name: str, name: str, value: dict[str, Any]) -> DrvOutput:
    """`DerivationOutput`'s JSON (`derivations.cc`) as the four fields of the ATerm.

    A fixed output's JSON names no path: the ATerm states the one its content address gives (`aterm.cc:352`).
    """
    path = f"/nix/store/{value['path']}" if "path" in value else ""
    if "hash" in value:
        algo, digest = sri_to_hex(value["hash"])
        hash_algo = METHOD_PREFIX[value["method"]] + algo
        address = fixed_output_address(hash_algo, digest)
        path = content_addressed_path(address, output_path_name(drv_name, name), [], "/nix/store")
        return DrvOutput(hash_algo=hash_algo, hash_value=digest, output_name=name, path=path)
    if "hashAlgo" in value:
        hash_value = "impure" if value.get("impure") else ""
        return DrvOutput(
            hash_algo=METHOD_PREFIX[value["method"]] + value["hashAlgo"],
            hash_value=hash_value,
            output_name=name,
            path=path,
        )
    return DrvOutput(hash_algo="", hash_value="", output_name=name, path=path)


# Any: one node of `inputs.drvs`, `{outputs, dynamicOutputs}` nested to any depth.
def node(value: dict[str, Any]) -> ChildMapNode:
    return ChildMapNode(
        outputs=list(value["outputs"]),
        children={name: node(child) for name, child in sorted(value["dynamicOutputs"].items())},
    )


# Any: a whole derivation's JSON.
def derivation(doc: dict[str, Any]) -> Derivation:
    """The derivation *doc* describes, as `parse_drv` builds it from the ATerm."""
    if doc["version"] != 4:
        raise ValueError(f"derivation JSON version {doc['version']}, the converter reads 4")
    simple: dict[StorePath, list[str]] = {}
    nested: dict[StorePath, ChildMapNode] = {}
    for base, value in doc["inputs"]["drvs"].items():
        if value["dynamicOutputs"]:
            nested[StorePath(base)] = node(value)
        else:
            simple[StorePath(base)] = list(value["outputs"])
    env = dict(doc["env"])
    if "structuredAttrs" in doc:
        # `StructuredAttrs::unparse`: nlohmann's `dump()`, keys sorted, no space.
        env["__json"] = json.dumps(doc["structuredAttrs"], sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return Derivation(
        outputs=[output(doc["name"], name, value) for name, value in sorted(doc["outputs"].items())],
        input_drvs=simple,
        input_srcs={StorePath(base) for base in doc["inputs"]["srcs"]},
        platform=doc["system"],
        builder=doc["builder"],
        args=list(doc["args"]),
        env=env,
        is_dynamic=bool(nested),
        dynamic_input_drvs=nested,
    )


def load(path: Path) -> Derivation:
    return derivation(json.loads(path.read_text(encoding="utf-8")))


# Any: a resolved derivation's JSON, whose `inputs` is a list of store paths.
def basic_derivation(doc: dict[str, Any]) -> BasicDerivation:
    """The `BasicDerivation` *doc* describes: a derivation with sources and no input derivation."""
    env = dict(doc["env"])
    if "structuredAttrs" in doc:
        env["__json"] = json.dumps(doc["structuredAttrs"], sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return BasicDerivation(
        outputs={
            name: DerivationOutput(path=o.path, method=o.hash_algo, hash_digest=o.hash_value)
            for name, value in doc["outputs"].items()
            for o in [output(doc["name"], name, value)]
        },
        input_srcs={StorePath(base) for base in doc["inputs"]},
        platform=doc["system"],
        builder=doc["builder"],
        args=list(doc["args"]),
        env=env,
    )


def comparable_basic(drv: BasicDerivation) -> dict[str, object]:
    return {
        "outputs": {k: (v.path, v.method, v.hash_digest) for k, v in sorted(drv.outputs.items())},
        "input_srcs": sorted(str(p) for p in drv.input_srcs),
        "platform": drv.platform,
        "builder": drv.builder,
        "args": list(drv.args),
        "env": dict(drv.env),
    }


def comparable_node(value: ChildMapNode) -> tuple[object, ...]:
    return (tuple(value.outputs), tuple((k, comparable_node(v)) for k, v in sorted(value.children.items())))


def comparable(drv: Derivation) -> dict[str, object]:
    """Every field of *drv*, the output paths included: `DrvOutput.__eq__` compares no path."""
    return {
        "outputs": [(o.output_name, o.path, o.hash_algo, o.hash_value) for o in drv.outputs],
        "input_drvs": {str(k): list(v) for k, v in sorted(drv.input_drvs.items(), key=lambda kv: str(kv[0]))},
        "dynamic_input_drvs": {
            str(k): comparable_node(v) for k, v in sorted(drv.dynamic_input_drvs.items(), key=lambda kv: str(kv[0]))
        },
        "input_srcs": sorted(str(p) for p in drv.input_srcs),
        "platform": drv.platform,
        "builder": drv.builder,
        "args": list(drv.args),
        "env": dict(drv.env),
        "is_dynamic": drv.is_dynamic,
    }
