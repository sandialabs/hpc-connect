# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

"""Tests for hpc_connect.schemas and hpc_connect.version."""

import jsonschema
import pytest

from hpc_connect.schemas import Schema
from hpc_connect.schemas import SchemaError
from hpc_connect.schemas import backend_schema
from hpc_connect.schemas import config_schema
from hpc_connect.schemas import flag_splitter
from hpc_connect.schemas import launch_schema
from hpc_connect.schemas import resource_schema

# ---------------------------------------------------------------------------
# flag_splitter
# ---------------------------------------------------------------------------


def test_flag_splitter_string():
    assert flag_splitter("--ntasks 4 --mem 8G") == ["--ntasks", "4", "--mem", "8G"]


def test_flag_splitter_list_passthrough():
    lst = ["--ntasks", "4"]
    assert flag_splitter(lst) == lst


def test_flag_splitter_bad_type_raises():
    with pytest.raises(ValueError):
        flag_splitter(42)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# Schema: JSON Schema validation, then normalization
# ---------------------------------------------------------------------------


def _tags_schema() -> Schema:
    def normalize(data):
        data.setdefault("tags", [])
        return data

    return Schema(
        {
            "type": "object",
            "properties": {"name": {"type": "string"}, "tags": {"type": "array"}},
            "required": ["name"],
        },
        normalize,
    )


def test_schema_validate_applies_defaults():
    result = _tags_schema().validate({"name": "foo"})
    assert result["name"] == "foo"
    assert result["tags"] == []


def test_schema_validate_does_not_overwrite_provided_value():
    result = _tags_schema().validate({"name": "foo", "tags": ["a", "b"]})
    assert result["tags"] == ["a", "b"]


def test_schema_validate_default_independent_instances():
    s = _tags_schema()
    r1 = s.validate({"name": "a"})
    r2 = s.validate({"name": "b"})
    r1["tags"].append(1)
    assert r2["tags"] == []


def test_schema_validate_does_not_modify_its_argument():
    data = {"default_options": "-a -b"}
    launch_schema.validate(data)
    assert data == {"default_options": "-a -b"}


def test_schema_rejects_an_invalid_json_schema():
    with pytest.raises(jsonschema.SchemaError):
        Schema({"type": "no-such-type"})


def test_schema_error_names_the_path_of_the_bad_value():
    with pytest.raises(SchemaError, match=r"^backends:0:submit:polling_interval: 'x' is not"):
        config_schema.validate({"backends": [{"type": "x", "submit": {"polling_interval": "x"}}]})


def test_schema_error_is_a_value_error():
    assert issubclass(SchemaError, ValueError)


# ---------------------------------------------------------------------------
# launch_schema
# ---------------------------------------------------------------------------


def test_launch_schema_minimal():
    result = launch_schema.validate({})
    assert result["default_options"] == []
    assert result["pre_options"] == []


def test_launch_schema_string_default_options_split():
    result = launch_schema.validate({"default_options": "--map-by core"})
    assert result["default_options"] == ["--map-by", "core"]


def test_launch_schema_full():
    data = {
        "name": "openmpi",
        "default_options": ["--map-by", "core"],
        "pre_options": [],
        "mpmd": {"local_options": [], "global_options": []},
    }
    result = launch_schema.validate(data)
    assert result["name"] == "openmpi"


# ---------------------------------------------------------------------------
# backend_schema
# ---------------------------------------------------------------------------


def test_backend_schema_minimal():
    result = backend_schema.validate({"type": "slurm"})
    assert result["type"] == "slurm"


def test_backend_schema_with_launch():
    data = {"type": "slurm", "name": "my.slurm", "launch": {"default_options": ["-v"]}}
    result = backend_schema.validate(data)
    assert result["name"] == "my.slurm"
    assert result["launch"]["default_options"] == ["-v"]


# ---------------------------------------------------------------------------
# config_schema
# ---------------------------------------------------------------------------


def test_config_schema_empty():
    result = config_schema.validate({})
    assert result["debug"] is False
    assert result["backends"] == []


def test_config_schema_with_backend():
    data = {"debug": True, "backend": "my.slurm", "backends": [{"type": "slurm", "name": "my.slurm"}]}
    result = config_schema.validate(data)
    assert result["debug"] is True
    assert len(result["backends"]) == 1


# ---------------------------------------------------------------------------
# defaults and rejections of the configuration schemas
# ---------------------------------------------------------------------------


def test_launch_schema_fills_every_default():
    assert launch_schema.validate({}) == {
        "default_options": [],
        "pre_options": [],
        "variables": {},
        "mpmd": {"local_options": [], "global_options": []},
    }
    assert launch_schema.validate({"mpmd": {"local_options": "-x 1"}})["mpmd"] == {
        "local_options": ["-x", "1"],
        "global_options": [],
    }


@pytest.mark.parametrize(
    "data",
    [
        {"extra": 1},
        {"default_options": 5},
        {"default_options": ["-a", 5]},
        {"default_options": "'unbalanced"},
        {"variables": {"A": 1}},
        {"name": None},
        {"mpmd": {"bogus": []}},
    ],
)
def test_launch_schema_rejects(data):
    with pytest.raises(SchemaError):
        launch_schema.validate(data)


def test_backend_schema_defaults_only_the_sections_given():
    assert backend_schema.validate({"type": "slurm"}) == {"type": "slurm"}
    result = backend_schema.validate({"type": "slurm", "submit": {}})
    assert result["submit"] == {"default_options": [], "polling_interval": -1.0}
    result = backend_schema.validate({"type": "slurm", "launch": {}})
    assert result["launch"]["mpmd"] == {"local_options": [], "global_options": []}
    assert backend_schema.validate({"type": "s", "config": {"a": 1}})["config"] == {"a": 1}


def test_backend_schema_polling_interval_is_a_float():
    result = backend_schema.validate({"type": "slurm", "submit": {"polling_interval": 5}})
    assert result["submit"]["polling_interval"] == 5.0
    assert isinstance(result["submit"]["polling_interval"], float)


@pytest.mark.parametrize(
    "data",
    [
        {},
        {"type": 1},
        {"type": "slurm", "bogus": 1},
        {"type": "slurm", "config": []},
        {"type": "slurm", "submit": {"default_options": "-A x"}},
        {"type": "slurm", "submit": {"polling_interval": True}},
        {"type": "slurm", "submit": {"bogus": 1}},
    ],
)
def test_backend_schema_rejects(data):
    with pytest.raises(SchemaError):
        backend_schema.validate(data)


def test_config_schema_normalizes_each_backend():
    result = config_schema.validate({"backends": [{"type": "x", "launch": {}}]})
    assert result["backends"][0]["launch"]["default_options"] == []


@pytest.mark.parametrize("data", [{"debug": "yes"}, {"backends": {}}, {"bogus": 1}])
def test_config_schema_rejects(data):
    with pytest.raises(SchemaError):
        config_schema.validate(data)


def test_resource_schema():
    tree = {
        "resources": [
            {
                "type": "node",
                "count": 1,
                "additional_properties": None,
                "resources": [{"type": "cpu", "count": 4, "unchecked": 1}],
            }
        ]
    }
    assert resource_schema.validate(tree) == tree
    assert resource_schema.validate({"resources": []}) == {"resources": []}


@pytest.mark.parametrize(
    "data",
    [
        {},
        {"resources": [{"type": "node", "count": True}]},
        {"resources": [{"type": "node", "count": 1, "extra": 2}]},
        {"resources": [{"type": "node"}]},
        {"resources": [{"type": "node", "count": 1, "additional_properties": []}]},
    ],
)
def test_resource_schema_rejects(data):
    with pytest.raises(SchemaError):
        resource_schema.validate(data)


# ---------------------------------------------------------------------------
# hpc_connect.version
# ---------------------------------------------------------------------------


def test_version_is_string():
    from hpc_connect import version as v

    assert isinstance(v.version, str)
    assert len(v.version) > 0


def test_version_starts_with_year():
    from hpc_connect import version as v

    # date-based version: "YY.M.D[+g...]"
    major = v.version.split(".")[0]
    assert major.isdigit() or "+" in v.version


def test_version_dunder():
    from hpc_connect import version as v

    assert isinstance(v.__version__, str)
    assert v.__version__ == v.version
