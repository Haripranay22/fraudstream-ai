"""Import boundaries in streaming/ (#50, #63). Pure Python (ast), so it runs in the Windows suite.

- streaming/ never imports generator/ (generator internals must not reach Spark).
- Only allowlisted check/eval modules may touch labels: the label topic, LABEL_FIELDS or
  streaming.eval_schemas. Scoring code reading labels = the model sees the answer.
"""

import ast
from pathlib import Path

import pytest

STREAMING = Path(__file__).resolve().parents[1] / "streaming"
LABEL_ALLOWED = {"eval_schemas.py", "smoke_read.py", "schemas.py"}
LABEL_NAMES = {"TOPIC_LABELS", "LABEL_FIELDS", "LABEL_SCHEMA", "LABEL_REQUIRED"}


def modules():
    return sorted(p for p in STREAMING.glob("*.py") if p.name != "__init__.py")


def imports(path):
    """(module, names) for every import in the file."""
    out = []
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            out += [(a.name, set()) for a in node.names]
        elif isinstance(node, ast.ImportFrom):
            out.append((node.module or "", {a.name for a in node.names}))
    return out


@pytest.mark.parametrize("path", modules(), ids=lambda p: p.name)
def test_streaming_never_imports_generator(path):
    assert not any(mod.split(".")[0] == "generator" for mod, _ in imports(path))


@pytest.mark.parametrize("path", [p for p in modules() if p.name not in LABEL_ALLOWED], ids=lambda p: p.name)
def test_only_eval_modules_touch_labels(path):
    for mod, names in imports(path):
        assert mod != "streaming.eval_schemas", f"{path.name} imports the label schema"
        assert not names & LABEL_NAMES, f"{path.name} imports {names & LABEL_NAMES}"
    assert "fraud.labels" not in path.read_text(encoding="utf-8"), f"{path.name} names the label topic"
