"""Alert desk, driven headless with Streamlit's AppTest on the built-in demo data (no Snowflake, no OpenAI)."""

from __future__ import annotations

from pathlib import Path

import pytest

pytest.importorskip("streamlit")
from streamlit.testing.v1 import AppTest  # noqa: E402

APP = str(Path(__file__).resolve().parents[1] / "explainer" / "app.py")


@pytest.fixture
def app(monkeypatch):
    monkeypatch.setenv("FRAUDSTREAM_DEMO", "1")
    at = AppTest.from_file(APP, default_timeout=60)
    at.run()
    assert not at.exception, at.exception
    return at


def headings(at) -> list[str]:
    return [h.value for h in at.subheader]


def test_page_loads_with_both_tabs_and_first_alert_open(app):
    assert [t.label for t in app.tabs] == ["Alerts", "Performance"]
    assert any("Impossible travel" in h for h in headings(app))
    assert any("Rules v1 catch" in m.value for m in app.markdown)             # performance headline rendered


def test_filter_to_one_merchant_alert_never_crashes(app):
    app.multiselect[1].select("CARD_TEST_MERCHANT").run()             # was: IndexError at view.iloc[picked]
    assert not app.exception
    assert any("Many cards probed at one merchant" in h for h in headings(app))
    assert [m.value for m in app.metric][0] == "1"                       # counts follow the filter


def test_filter_that_matches_nothing_shows_a_message(app):
    app.multiselect[0].select("decline").run()
    app.multiselect[1].select("CARD_TEST_MERCHANT").run()
    assert not app.exception and any("No alerts match" in i.value for i in app.info)


def test_analyst_decision_is_recorded_end_to_end(app):
    app.text_input[0].input("called customer, not them").run()
    next(b for b in app.button if b.label == "✅ Confirmed fraud").click().run()
    assert not app.exception
    recorded = [c.value for c in app.caption if c.value.startswith("Recorded:")]
    assert recorded and "Confirmed fraud" in recorded[0] and "called customer" in recorded[0]
    assert any(m.label == "✅ Confirmed fraud" and m.value == "1" for m in app.metric)   # Performance tab summary
