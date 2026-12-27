"""Definitions are data: they cannot name code, escape the store or hide values."""

from __future__ import annotations

import pytest

from wisen_sparkchaos.exceptions import ChaosError, ConfigurationError
from wisen_sparkchaos.experiment import experiment_from_dict
from wisen_sparkchaos.security import contained, load_document, parse_document, redact, redact_text

BASE = "experiment: {name: n}\nworkload: {reference: w}\nhypothesis: {job_completes: true}\n"
FAULT = "fault: {type: service, target: api}\n"


@pytest.mark.parametrize(
    "text",
    [
        "a: !!python/object/apply:os.system ['echo x']",
        "a: !!python/name:os.system",
        "a: &x [1]\nb: [*x, *x]",
        "a: 1\na: 2",
        "? [1, 2]\n: x",
        "- 1",
        "{",
        "a: " + "[" * 5000,
        "x" * 1_000_001,
    ],
    ids=str.__len__,
)
def test_bad_yaml(text):
    with pytest.raises(ConfigurationError):
        parse_document(text)


@pytest.mark.parametrize(
    "text",
    [
        BASE + FAULT + "command: rm -rf /",
        BASE + "fault: {type: service, target: api, command: ls}",
        BASE + "fault: {type: nope}",
        BASE + "fault: {type: ServiceFault}",
        BASE.replace("reference: w", "import: os:system") + FAULT,
        BASE.replace("job_completes: true", "checks: {x: 'lambda: 1'}") + FAULT,
        BASE + FAULT + "safety: {allow_production: true, x: 1}",
        BASE + "fault: {type: service, target: api, failures: -1}",
        BASE + "fault: {type: service, target: api, duration_seconds: .inf}",
        "experiment: {}\n" + FAULT,
    ],
)
def test_bad_definitions(text, chaos):
    with pytest.raises(ChaosError):
        loaded = experiment_from_dict(parse_document(text))
        chaos.plan(loaded.experiment)


def test_files(tmp_path):
    with pytest.raises(ConfigurationError):
        load_document(tmp_path / "none.yaml")
    (tmp_path / "b.yaml").write_bytes(b"\xff\xfe\x00")
    with pytest.raises(ConfigurationError):
        load_document(tmp_path / "b.yaml")
    (tmp_path / "big.yaml").write_bytes(b"#" * 1_000_001)
    with pytest.raises(ConfigurationError, match="larger"):
        load_document(tmp_path / "big.yaml")
    (tmp_path / "e.json").write_text("{}")
    assert load_document(tmp_path / "e.json") == {} == parse_document("")


@pytest.mark.parametrize("bad", ["..", ".", "", "../x", "a/../../x", "/etc", "C:/Windows"])
def test_contained(tmp_path, bad):
    root = tmp_path / "root"
    root.mkdir()
    with pytest.raises(ConfigurationError):
        contained(root, bad)
    assert contained(root, "a/b") == (root / "a/b").resolve()


@pytest.mark.parametrize(
    "secret",
    ["hunter2hunter2"],
)
def test_redaction(secret):
    for text in (f"password={secret}", f"jdbc:postgresql://u:{secret}@h/db", f"Bearer {secret}", f"api_key: '{secret}'",
                 f'{{"token": "{secret}"}}', f"-----BEGIN RSA PRIVATE KEY-----\n{secret}"):  # fmt: skip
        assert secret not in redact_text(text), text
    assert redact({"db_password": secret, "n": [{"apiKey": secret}], "tokens": 5}) == {
        "db_password": "***",
        "n": [{"apiKey": "***"}],
        "tokens": 5,
    }
    assert redact_text("ordinary text, 5 tokens") == "ordinary text, 5 tokens"
