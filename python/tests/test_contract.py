"""The hand-written models in `baid.models` against the pinned API contract.

`contract/openapi.yaml` is a copy of the server's `api/openapi.yaml`. These tests fail when
the two copies differ, and when a model disagrees with the pinned copy on a field's name,
whether it is required, its type, or an enumeration's values. To take up a contract change:
copy `api/openapi.yaml` over `contract/openapi.yaml`, then update the models until this
passes.
"""

from __future__ import annotations

import types
from datetime import datetime
from pathlib import Path
from typing import Any, Union, get_args, get_origin

import pytest
import yaml
from pydantic import AwareDatetime, BaseModel

from baid import models

PYTHON_DIR = Path(__file__).resolve().parents[1]
PINNED = PYTHON_DIR / "contract" / "openapi.yaml"
SERVER_COPY = PYTHON_DIR.parent / "api" / "openapi.yaml"

Spec = dict[str, Any]
Schema = dict[str, Any]


@pytest.fixture(scope="module")
def spec() -> Spec:
    loaded: Spec = yaml.safe_load(PINNED.read_text(encoding="utf-8"))
    return loaded


def schema_at(spec: Spec, *path: str) -> Schema:
    node: Any = spec
    for key in path:
        node = node[key]
    assert isinstance(node, dict)
    return node


def component(spec: Spec, name: str) -> Schema:
    return schema_at(spec, "components", "schemas", name)


# Each model and where its schema lives in the contract.
MODELS: dict[type[BaseModel], tuple[str, ...]] = {
    models.RecallRequest: ("components", "schemas", "RecallRequest"),
    models.RecallResponse: ("components", "schemas", "RecallResponse"),
    models.MemoryItem: ("components", "schemas", "MemoryItem"),
    models.RememberRequest: ("components", "schemas", "RememberRequest"),
    models.RememberResponse: ("components", "schemas", "RememberResponse"),
    models.StaleWrite: ("components", "schemas", "StaleWrite"),
    models.LedgerReadRequest: ("components", "schemas", "LedgerReadRequest"),
    models.LedgerCheckRequest: ("components", "schemas", "LedgerCheckRequest"),
    models.LedgerWriteRequest: ("components", "schemas", "LedgerWriteRequest"),
    models.LedgerReleaseRequest: ("components", "schemas", "LedgerReleaseRequest"),
    models.Reservation: ("components", "schemas", "Reservation"),
    models.LedgerCheckResponse: ("components", "schemas", "LedgerCheckResponse"),
    models.ErrorBody: ("components", "schemas", "Error"),
    models.ErrorDetail: ("components", "schemas", "Error", "properties", "error"),
    models.Status: ("components", "schemas", "Status"),
    models.EntityView: ("components", "schemas", "EntityView"),
    models.UndoneWrite: ("components", "schemas", "UndoneWrite"),
    models.WriteRecord: ("components", "schemas", "WriteRecord"),
    models.EntityHistory: ("components", "schemas", "EntityHistory"),
    models.WriteResponse: ("components", "schemas", "WriteResponse"),
    models.WhoAmI: (
        "paths",
        "/v1/whoami",
        "get",
        "responses",
        "200",
        "content",
        "application/json",
        "schema",
    ),
}

REQUESTS = (
    models.RecallRequest,
    models.RememberRequest,
    models.LedgerReadRequest,
    models.LedgerCheckRequest,
    models.LedgerWriteRequest,
    models.LedgerReleaseRequest,
)

# Schemas named in a `$ref`, by the model that stands for them.
MODEL_FOR_REF: dict[str, type[BaseModel]] = {
    path[2]: model
    for model, path in MODELS.items()
    if len(path) == 3 and path[:2] == ("components", "schemas")
}


def test_pinned_contract_matches_the_server_copy() -> None:
    if not SERVER_COPY.exists():
        pytest.skip("not inside the BAiD repository; the pinned copy is the contract")
    server = SERVER_COPY.read_bytes().replace(b"\r\n", b"\n")
    pinned = PINNED.read_bytes().replace(b"\r\n", b"\n")
    assert pinned == server, (
        "python/contract/openapi.yaml differs from api/openapi.yaml: copy it over and update "
        "baid.models until tests/test_contract.py passes"
    )


def test_every_component_schema_is_covered_or_known_to_be_primitive(spec: Spec) -> None:
    primitive = {"TenantId", "SessionId", "EntityId", "ReservationId"}
    covered = set(MODEL_FOR_REF)
    assert set(spec["components"]["schemas"]) == covered | primitive


# --- Field names, required fields and types ------------------------------------------------


def resolve(spec: Spec, schema: Schema) -> Schema:
    """Follow a local `$ref`; `#/components/schemas/X` only."""
    ref = schema.get("$ref")
    if ref is None:
        return schema
    prefix = "#/components/schemas/"
    assert isinstance(ref, str) and ref.startswith(prefix), ref
    return component(spec, ref.removeprefix(prefix))


def schema_shape(spec: Spec, schema: Schema) -> tuple[str, bool]:
    """A field's schema as (shape, nullable), e.g. ("array[string]", False)."""
    ref = schema.get("$ref")
    if isinstance(ref, str) and ref.removeprefix("#/components/schemas/") in MODEL_FOR_REF:
        return f"object[{ref.removeprefix('#/components/schemas/')}]", False
    schema = resolve(spec, schema)
    kinds = schema["type"] if isinstance(schema["type"], list) else [schema["type"]]
    nullable = "null" in kinds
    (kind,) = [k for k in kinds if k != "null"]
    if kind == "array":
        inner, inner_nullable = schema_shape(spec, schema["items"])
        assert not inner_nullable
        return f"array[{inner}]", nullable
    if kind == "string" and schema.get("format") == "date-time":
        return "datetime", nullable
    if kind == "object" and "properties" in schema:
        name = next(m.__name__ for m, p in MODELS.items() if schema_at(spec, *p) is schema)
        return f"object[{name}]", nullable
    return kind, nullable


def annotation_shape(annotation: Any) -> tuple[str, bool]:
    """A model field's annotation in the same form as `schema_shape`."""
    origin = get_origin(annotation)
    if origin in (Union, types.UnionType):
        args = [a for a in get_args(annotation) if a is not type(None)]
        (inner,) = args
        return annotation_shape(inner)[0], True
    if origin is list:
        (item,) = get_args(annotation)
        inner, inner_nullable = annotation_shape(item)
        assert not inner_nullable
        return f"array[{inner}]", False
    if annotation in (datetime, AwareDatetime):
        return "datetime", False
    if isinstance(annotation, type) and issubclass(annotation, BaseModel):
        refs = {m: name for name, m in MODEL_FOR_REF.items()}
        return f"object[{refs.get(annotation, annotation.__name__)}]", False
    simple = {str: "string", int: "integer", float: "number", bool: "boolean"}
    return simple[annotation], False


@pytest.mark.parametrize("model", list(MODELS), ids=lambda m: m.__name__)
def test_model_has_exactly_the_contract_fields(spec: Spec, model: type[BaseModel]) -> None:
    schema = schema_at(spec, *MODELS[model])
    assert set(model.model_fields) == set(schema["properties"])


@pytest.mark.parametrize("model", list(MODELS), ids=lambda m: m.__name__)
def test_model_requires_exactly_the_contract_required_fields(
    spec: Spec, model: type[BaseModel]
) -> None:
    schema = schema_at(spec, *MODELS[model])
    required = {name for name, field in model.model_fields.items() if field.is_required()}
    assert required == set(schema.get("required", []))


@pytest.mark.parametrize("model", list(MODELS), ids=lambda m: m.__name__)
def test_model_field_types_match_the_contract(spec: Spec, model: type[BaseModel]) -> None:
    schema = schema_at(spec, *MODELS[model])
    required = set(schema.get("required", []))
    for name, field in model.model_fields.items():
        want, want_nullable = schema_shape(spec, schema["properties"][name])
        got, got_nullable = annotation_shape(field.annotation)
        assert got == want, f"{model.__name__}.{name}: {got} vs contract {want}"
        if want_nullable:
            assert got_nullable, f"{model.__name__}.{name} must accept null"
        elif got_nullable:
            # None stands for "absent", which only an optional field may be.
            assert name not in required, f"{model.__name__}.{name} must not accept null"


@pytest.mark.parametrize("model", REQUESTS, ids=lambda m: m.__name__)
def test_request_models_refuse_unknown_fields_like_the_contract(
    spec: Spec, model: type[BaseModel]
) -> None:
    assert schema_at(spec, *MODELS[model]).get("additionalProperties") is False
    assert model.model_config.get("extra") == "forbid"


@pytest.mark.parametrize(
    "model", [m for m in MODELS if m not in REQUESTS], ids=lambda m: m.__name__
)
def test_response_models_ignore_unknown_fields(model: type[BaseModel]) -> None:
    # The API changes additively; an older SDK must accept a newer server's answers.
    assert model.model_config.get("extra") == "ignore"


# --- Enumerations ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("known", "path"),
    [
        (models.KNOWN_ERROR_CODES, ("Error", "properties", "error", "properties", "code")),
        (models.KNOWN_CACHE_VALUES, ("RecallResponse", "properties", "cache")),
        (models.KNOWN_STATUS_VALUES, ("Status", "properties", "status")),
    ],
    ids=["error code", "cache", "status"],
)
def test_known_values_match_the_contract_enumeration(
    spec: Spec, known: frozenset[str], path: tuple[str, ...]
) -> None:
    assert known == set(schema_at(spec, "components", "schemas", *path)["enum"])


# --- The contract's own examples -------------------------------------------------------------


@pytest.mark.parametrize(
    ("model", "path"),
    [
        (models.RecallRequest, "/v1/recall"),
        (models.RememberRequest, "/v1/remember"),
        (models.LedgerReadRequest, "/v1/ledger/reads"),
        (models.LedgerCheckRequest, "/v1/ledger/check"),
        (models.LedgerWriteRequest, "/v1/ledger/writes"),
        (models.LedgerReleaseRequest, "/v1/ledger/release"),
    ],
    ids=[
        "recall",
        "remember",
        "ledger reads",
        "ledger check",
        "ledger writes",
        "ledger release",
    ],
)
def test_request_examples_in_the_contract_are_valid(
    spec: Spec, model: type[BaseModel], path: str
) -> None:
    body = schema_at(spec, "paths", path, "post", "requestBody", "content", "application/json")
    request = model.model_validate(body["example"])
    assert request.model_dump(mode="json", exclude_none=True) == body["example"]
