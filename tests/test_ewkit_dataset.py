import json

import pytest

from servicex import query
from servicex.ewkit.ewkit import EWKitQuery
from servicex.servicex_client import _load_ServiceXSpec

CONFIG = "CommonServices:\n  runSystematics: False\n"


@pytest.fixture
def config(tmp_path):
    path = tmp_path / "RadiativeDecays" / "config.yaml"
    path.parent.mkdir()
    path.write_text(CONFIG)
    return path


def extending(tmp_path, text):
    path = tmp_path / "RadiativeCSE" / "config.yaml"
    path.parent.mkdir()
    path.write_text(text)
    return path


def selection(**options):
    return json.loads(EWKitQuery(**options).generate_selection_string())


def test_plugin():
    assert query.EWKit is EWKitQuery
    assert EWKitQuery.default_codegen == "ewkit"


def test_defaults(config):
    assert selection(analysis="RadiativeDecays", config=str(config)) == {
        "analysis": "RadiativeDecays",
        "config": CONFIG,
        "max_events": -1,
        "systematics": None,
        "no_filter": False,
        "no_thinning": False,
    }


def test_options(config):
    options = {
        "analysis": "DiTaus",
        "max_events": 100,
        "systematics": True,
        "no_filter": True,
        "no_thinning": True,
        "image": "sslhep/ewkit:v1-1",
    }
    assert selection(config=config, **options) == {**options, "config": CONFIG}


def test_extend_sends_the_base_config(tmp_path, config):
    text = "Extend: '../RadiativeDecays/config.yaml'\nMuons: []\n"
    sent = selection(analysis="RadiativeCSE", config=extending(tmp_path, text))
    assert sent["config"] == text
    assert sent["base_config"] == CONFIG


def test_extend_without_the_base_config(tmp_path):
    path = extending(tmp_path, "Extend: ../nowhere/config.yaml\n")
    with pytest.raises(FileNotFoundError, match="nowhere"):
        selection(analysis="RadiativeCSE", config=path)


def test_extend_twice(tmp_path, config):
    config.write_text("Extend: other.yaml\n")
    path = extending(tmp_path, "Extend: ../RadiativeDecays/config.yaml\n")
    with pytest.raises(ValueError, match="follows only one"):
        selection(analysis="RadiativeCSE", config=path)


def test_config_is_not_a_mapping(config):
    config.write_text("just text")
    with pytest.raises(ValueError, match="YAML mapping"):
        selection(analysis="RadiativeDecays", config=config)


@pytest.mark.parametrize(
    "change, message",
    [
        ({"analysis": "../DiTaus"}, "analysis"),
        ({"config": "nowhere.yaml"}, "config"),
        ({"max_events": 0}, "positive, or -1"),
        ({"systematics": "perhaps"}, "systematics"),
    ],
)
def test_bad_options(config, change, message):
    with pytest.raises(ValueError, match=message):
        EWKitQuery(**{"analysis": "DiTaus", "config": config, **change})


def test_yaml_needs_a_mapping(tmp_path):
    spec = tmp_path / "spec.yaml"
    spec.write_text("""
Sample:
  - Name: ewkit
    Dataset: !Rucio scope:name
    Query: !EWKit analysis=DiTaus
""")
    with pytest.raises(ValueError, match="mapping of options"):
        _load_ServiceXSpec(spec)
