"""ml/dataset.py: labels are joined last and can't reach the model inputs (#74-#76)."""

import ast
from pathlib import Path

import pytest

pytest.importorskip("pandas")

from ml.dataset import MODEL_INPUTS, X, build  # noqa: E402
from streaming import features  # noqa: E402

ML = Path(__file__).resolve().parents[1] / "ml"


def raw(txn_id, minute, card="card_1", amount=20.0, status="approved"):
    return {"txn_id": txn_id, "card_id": card, "customer_id": "c1", "merchant_id": "m1", "mcc": "5411",
            "amount": amount, "currency": "USD", "channel": "online", "lat": None, "lon": None,
            "status": status, "event_time": f"2026-09-01T10:{minute:02d}:00.000Z"}


RAW = [raw(f"t{i}", i) for i in range(6)]
LABELS = [{"txn_id": "t5", "fraud_pattern": "velocity_burst", "attack_id": "a", "attack_seq": 1,
           "label_time": "2026-09-02T00:00:00.000Z"}]


def test_model_inputs_are_exactly_the_allowlist_plus_rule_codes():
    x = X(build(RAW, LABELS, norms={"5411": 60.0}))
    assert list(x.columns) == list(MODEL_INPUTS)
    assert list(x.columns[:len(features.FEATURES)]) == list(features.FEATURES)
    assert x["rule_VELOCITY_BURST"].tolist() == [0, 0, 0, 0, 1, 1]


def test_labels_never_change_features_or_rule_codes():
    a = build(RAW, LABELS, norms={"5411": 60.0})
    b = build(RAW, [], norms={"5411": 60.0})
    assert X(a).equals(X(b)) and a["rule_codes"].equals(b["rule_codes"])
    assert a["fraud"].tolist() == [0, 0, 0, 0, 0, 1] and b["fraud"].sum() == 0


def test_rule_codes_match_the_rules():
    df = build(RAW, [], norms={"5411": 60.0})
    assert df["rule_codes"].tolist()[-2:] == ["VELOCITY_BURST", "VELOCITY_BURST"]


def test_only_the_first_copy_of_a_txn_id_counts():
    df = build(RAW + [RAW[0]], [], norms={"5411": 60.0})
    assert len(df) == len(RAW)


def test_raw_records_with_extra_fields_are_refused():
    with pytest.raises(AssertionError):
        build([{**RAW[0], "fraud_pattern": "x"}], [], norms={})


@pytest.mark.parametrize("path", sorted(p for p in ML.glob("*.py") if p.name != "sources.py"),
                         ids=lambda p: p.name)
def test_only_sources_py_imports_the_generator(path):
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            mods = [a.name for a in node.names] if isinstance(node, ast.Import) else [node.module or ""]
            assert not any(m.split(".")[0] == "generator" for m in mods), path.name


def test_mcc_uses_the_given_category_list_and_unknown_is_missing():
    df = build(RAW, [], norms={"5411": 60.0})
    assert X(df, ["0000", "5411"])["mcc"].cat.codes.tolist() == [1] * len(RAW)   # code from the list
    assert X(df, ["9999"])["mcc"].isna().all()                                    # unseen mcc
