"""#113 batch shadow scoring: skips cleanly without a model (host); scoring itself is tested in the container."""

import pytest

pytest.importorskip("pandas")


def test_no_model_means_skip_not_fail(tmp_path, capsys, monkeypatch):
    import sys

    from ml import score_batch
    monkeypatch.setattr(sys, "argv", ["score_batch", "--model", str(tmp_path / "missing")])
    assert score_batch.main() == 0
    assert "skipping shadow scores" in capsys.readouterr().out
