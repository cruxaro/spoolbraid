import hashlib
import json
import math
import re
from typing import Annotated

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError
from pydantic import BaseModel, ConfigDict, Field, StringConstraints, model_validator

Name = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9-]{0,39}$")]
EVENT = re.compile(r"[A-Za-z0-9_.:-]{1,100}")
FIELD = re.compile(r"[A-Za-z_][A-Za-z0-9_-]{0,63}")
LIMIT = 262144


class IntegrationError(ValueError):
    def __init__(self, code, *, transient=False, after=None):
        super().__init__(code)
        self.code = code
        self.transient = transient
        self.after = after


def packed(obj):
    return json.dumps(
        obj, sort_keys=True, ensure_ascii=True, separators=(",", ":"), allow_nan=False
    )


def fingerprint(obj):
    return hashlib.sha256(packed(obj).encode()).hexdigest()


def decode(value, limit=LIMIT):
    if len(value) > limit:
        raise IntegrationError("document-too-large")

    def unique(pairs):
        output = {}
        for key, val in pairs:
            if key in output:
                raise IntegrationError("duplicate-json-field")
            output[key] = val
        return output

    def invalid(_):
        raise IntegrationError("non-finite-json-value")

    def finite(raw):
        output = float(raw)
        if not math.isfinite(output):
            raise IntegrationError("non-finite-json-value")
        return output

    try:
        return json.loads(
            value, object_pairs_hook=unique, parse_constant=invalid, parse_float=finite
        )
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise IntegrationError("invalid-json") from exc


class Strict(BaseModel):
    model_config = ConfigDict(
        extra="forbid", strict=True, hide_input_in_errors=True, allow_inf_nan=False
    )


class ConnectorSpec(Strict):
    kind: Name
    file: str | None = None
    port: int | None = Field(default=None, ge=1024, le=65535)
    path: str | None = Field(default=None, pattern=r"^/[A-Za-z0-9/_-]{1,125}$")
    credential: str | None = Field(default=None, pattern=r"^[A-Z][A-Z0-9_]{0,47}$")
    idempotent: bool = False

    @model_validator(mode="after")
    def options(self):
        if self.kind == "http":
            if not self.port or not self.path or self.file:
                raise ValueError("HTTP connectors need a numeric loopback port and fixed path")
        elif self.kind == "webhook":
            if self.file or self.port or self.path or not self.credential:
                raise ValueError("webhook sources need a credential environment key")
        elif not self.file or self.port or self.path or self.credential:
            raise ValueError("local file-based connectors need a relative file or directory")
        if self.file and not re.fullmatch(
            r"[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+)?(?:/[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+)?){0,5}",
            self.file,
        ):
            raise ValueError("invalid local workspace-relative path")
        return self


class Condition(Strict):
    field: str = Field(min_length=1, max_length=128)
    equals: str | int | bool


class Route(Strict):
    name: Name
    sink: ConnectorSpec
    mapping: dict[str, str] = Field(min_length=1, max_length=80)
    output_schema: dict
    when: Condition | None = None

    @model_validator(mode="after")
    def valid_mapping(self):
        if self.sink.kind == "http" and not self.sink.idempotent:
            raise ValueError("declare the HTTP destination's durable idempotency contract")
        if any(
            not FIELD.fullmatch(name) or not dotted(source) for name, source in self.mapping.items()
        ):
            raise ValueError("map fields with simple dot-separated object paths")
        if self.when and not dotted(self.when.field):
            raise ValueError("invalid route filter path")
        check_schema(self.output_schema)
        return self


class Workflow(Strict):
    name: Name
    version: Name
    source: ConnectorSpec
    input_schema: dict
    routes: list[Route] = Field(min_length=1, max_length=8)
    max_attempts: int = Field(default=6, ge=2, le=12)

    @model_validator(mode="after")
    def unique_routes(self):
        if len({route.name for route in self.routes}) != len(self.routes):
            raise ValueError("route names must be unique")
        check_schema(self.input_schema)
        return self


def dotted(path):
    pieces = path.split(".")
    return len(pieces) <= 8 and all(FIELD.fullmatch(name) for name in pieces)


def check_schema(schema):
    if len(packed(schema)) > 16384:
        raise ValueError("schema exceeds the allowed size")
    prohibited = {"$ref", "$dynamicRef", "$recursiveRef", "pattern", "patternProperties"}
    todo = [(schema, 0)]
    while todo:
        part, depth = todo.pop()
        if depth > 12:
            raise ValueError("schema nesting limit exceeded")
        if isinstance(part, dict):
            if prohibited.intersection(part):
                raise ValueError("external schema references and regular expressions are disabled")
            todo.extend((item, depth + 1) for item in part.values())
        elif isinstance(part, list):
            todo.extend((item, depth + 1) for item in part)
    if schema.get("$schema", "https://json-schema.org/draft/2020-12/schema") not in (
        "https://json-schema.org/draft/2020-12/schema",
        "https://json-schema.org/draft/2020-12/schema#",
    ):
        raise ValueError("use Draft 2020-12 JSON Schema")
    try:
        Draft202012Validator.check_schema(schema)
    except SchemaError as exc:
        raise ValueError("invalid JSON Schema") from exc


def verify(schema, payload, stage):
    try:
        issue = next(Draft202012Validator(schema).iter_errors(payload), None)
    except RecursionError as exc:
        raise IntegrationError(f"{stage}-too-deep") from exc
    if issue:
        reason = issue.validator if isinstance(issue.validator, str) else "contract"
        raise IntegrationError(f"{stage}-schema-{reason}")


def lookup(payload, path):
    cursor = payload
    for field in path.split("."):
        if not isinstance(cursor, dict) or field not in cursor:
            raise IntegrationError("mapping-field-missing")
        cursor = cursor[field]
    return cursor


def mapped(route, payload):
    out = {target: lookup(payload, source) for target, source in route.mapping.items()}
    verify(route.output_schema, out, "output")
    if len(packed(out)) > LIMIT:
        raise IntegrationError("mapped-payload-too-large")
    return out


def event(obj):
    if (
        not isinstance(obj, dict)
        or set(obj) != {"id", "payload"}
        or not isinstance(obj["id"], str)
        or not EVENT.fullmatch(obj["id"])
        or not isinstance(obj["payload"], dict)
    ):
        raise IntegrationError("invalid-event-envelope")
    if len(packed(obj["payload"])) > LIMIT:
        raise IntegrationError("event-payload-too-large")
    return obj
