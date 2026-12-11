# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT
"""Configuration schemas, validated with JSON Schema (draft 2020-12, :mod:`jsonschema`).

JSON Schema only validates.  Each :class:`Schema` pairs a JSON Schema with a *normalize*
function that fills in defaults and converts values (a string of flags to a list, a number
to a float) once the value is known to be valid.  :meth:`Schema.validate` does both and
returns the normalized copy, leaving its argument alone.
"""

import copy
import shlex
from typing import Any
from typing import Callable

from jsonschema import Draft202012Validator
from jsonschema import FormatChecker
from jsonschema.exceptions import ValidationError
from jsonschema.exceptions import best_match

formats = FormatChecker(())


class SchemaError(ValueError):
    """A value does not match its schema; the message names where in the value."""


@formats.checks("shell-words", raises=ValueError)
def _is_shell_words(value: object) -> bool:
    if isinstance(value, str):
        shlex.split(value)
    return True


def flag_splitter(arg: list[str] | str) -> list[str]:
    if isinstance(arg, str):
        return shlex.split(arg)
    elif not isinstance(arg, list) or not all(isinstance(_, str) for _ in arg):
        raise ValueError("expected list[str]")
    return arg


class Schema:
    """A JSON Schema and the function that normalizes a value valid against it.

    Args:
        schema: The JSON Schema.
        normalize: Called with a deep copy of a valid value; returns the value with
            defaults filled in and conversions made.  ``None`` returns the copy as is.
    """

    def __init__(self, schema: dict[str, Any], normalize: Callable[[Any], Any] | None = None) -> None:
        Draft202012Validator.check_schema(schema)
        self.schema = schema
        self.normalize = normalize
        self._validator = Draft202012Validator(schema, format_checker=formats)

    def validate(self, data: Any, *, where: str = "") -> Any:
        """Return *data* normalized; raise :class:`SchemaError` if it does not match.

        The message starts with the path of the value that does not match: *where*, then
        the keys and indices below it, separated by ``:``.
        """
        if (error := best_match(self._validator.iter_errors(data))) is not None:
            raise SchemaError(describe(error, where=where))
        data = copy.deepcopy(data)
        return data if self.normalize is None else self.normalize(data)


def describe(error: ValidationError, *, where: str = "") -> str:
    """*error*'s message, after the path of the value it is about."""
    parts = [where, *map(str, error.absolute_path)] if where else list(map(str, error.absolute_path))
    path = ":".join(parts)
    return f"{path}: {_message(error)}" if path else _message(error)


def _message(error: ValidationError) -> str:
    if error.validator == "format" and error.validator_value == "shell-words":
        return f"{error.instance!r} is not a string of shell words (unbalanced quotes?)"
    if error.validator in ("anyOf", "oneOf") and error.context:
        # The alternatives' errors, each the best of its branch, say what would match.
        branches: dict[Any, list[ValidationError]] = {}
        for sub in error.context:
            branches.setdefault(sub.relative_schema_path[0], []).append(sub)
        wanted = []
        for subs in branches.values():
            if (best := best_match(subs)) is not None:
                at = ":".join(map(str, best.relative_path))
                wanted.append(f"{at}: {_message(best)}" if at else _message(best))
        return f"{error.instance!r} matches none of: " + "; ".join(wanted)
    return error.message


STRING: dict[str, Any] = {"type": "string"}
LIST_OF_STR: dict[str, Any] = {"type": "array", "items": STRING}
#: A list of flags, or a string of them that is split as a shell would split it.
FLAGS: dict[str, Any] = {"anyOf": [{"type": "string", "format": "shell-words"}, LIST_OF_STR]}
DICT_STR_STR: dict[str, Any] = {"type": "object", "additionalProperties": STRING}


def mpmd_defaults() -> dict[str, list]:
    return {"local_options": list(), "global_options": list()}


def submit_defaults() -> dict[str, Any]:
    return {"default_options": list(), "polling_interval": -1.0}


def launch_defaults() -> dict[str, Any]:
    return {"default_options": list(), "pre_options": list(), "mpmd": mpmd_defaults()}


LAUNCH: dict[str, Any] = {
    "type": "object",
    "properties": {
        "name": STRING,
        "default_options": FLAGS,
        "pre_options": FLAGS,
        "variables": DICT_STR_STR,
        "mpmd": {
            "type": "object",
            "properties": {"local_options": FLAGS, "global_options": FLAGS},
            "additionalProperties": False,
        },
    },
    "additionalProperties": False,
}


def normalize_launch(data: dict[str, Any]) -> dict[str, Any]:
    data["default_options"] = flag_splitter(data.get("default_options", []))
    data["pre_options"] = flag_splitter(data.get("pre_options", []))
    data.setdefault("variables", {})
    mpmd = data.setdefault("mpmd", {})
    mpmd["local_options"] = flag_splitter(mpmd.get("local_options", []))
    mpmd["global_options"] = flag_splitter(mpmd.get("global_options", []))
    return data


launch_schema = Schema(LAUNCH, normalize_launch)


SUBMIT: dict[str, Any] = {
    "type": "object",
    "properties": {"default_options": LIST_OF_STR, "polling_interval": {"type": "number"}},
    "additionalProperties": False,
}

BACKEND: dict[str, Any] = {
    "type": "object",
    "properties": {
        "type": STRING,
        "name": STRING,
        "config": {"type": "object"},
        "launch": LAUNCH,
        "submit": SUBMIT,
    },
    "required": ["type"],
    "additionalProperties": False,
}


def normalize_backend(data: dict[str, Any]) -> dict[str, Any]:
    if "launch" in data:
        data["launch"] = normalize_launch(data["launch"])
    if "submit" in data:
        submit = data["submit"]
        submit.setdefault("default_options", [])
        submit["polling_interval"] = float(submit.get("polling_interval", -1.0))
    return data


backend_schema = Schema(BACKEND, normalize_backend)


CONFIG: dict[str, Any] = {
    "type": "object",
    "properties": {
        "debug": {"type": "boolean"},
        "backend": STRING,
        "backends": {"type": "array", "items": BACKEND},
    },
    "additionalProperties": False,
}


def normalize_config(data: dict[str, Any]) -> dict[str, Any]:
    data.setdefault("debug", False)
    data["backends"] = [normalize_backend(b) for b in data.get("backends", [])]
    return data


config_schema = Schema(CONFIG, normalize_config)


RESOURCE_NODE: dict[str, Any] = {
    "type": "object",
    "properties": {
        "type": STRING,
        "count": {"type": "integer"},
        "additional_properties": {"type": ["object", "null"]},
        # Deliberately not recursive: nested resources are accepted as given
        "resources": {"type": "array"},
    },
    "required": ["type", "count"],
    "additionalProperties": False,
}

resource_schema = Schema(
    {
        "type": "object",
        "properties": {"resources": {"type": "array", "items": RESOURCE_NODE}},
        "required": ["resources"],
        "additionalProperties": False,
    }
)
