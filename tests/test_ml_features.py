"""2.09: the model's feature list never contains a label, an id, or the rules' own decision (#91)."""

import pytest

pd = pytest.importorskip("pandas")

from ml.features import EXCLUDED, FEATURES  # noqa: E402
from streaming.schemas import LABEL_FIELDS, SCORED_FIELDS  # noqa: E402


def test_no_excluded_or_label_field_is_a_feature():
    assert not set(FEATURES) & (set(EXCLUDED) | set(LABEL_FIELDS))


def test_every_raw_input_exists_on_the_scored_topic():
    from ml.features import NUMERIC
    assert set(NUMERIC) | {"baseline_source", "channel", "status", "mcc"} <= set(SCORED_FIELDS)
