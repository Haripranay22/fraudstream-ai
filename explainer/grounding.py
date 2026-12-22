"""5.02 number check (#109, tightened in #123): every number in an explanation must come from a query result.

A number in the answer is grounded if it matches a number in the results after the rounding the answer shows
(1,943.27 -> "1,943", "1943.3"), including the parts of a date or time ("2026-09-05", "01:09"). A percentage must
match a ratio in the results (0.894 -> "89%", "89.4%") or a percentage written in a rule definition ("50%").
Ids and codes (txn:..., merch_00163, VEL_5_IN_10M) may be quoted whole; digits inside them support nothing.
0 and 1 are always allowed ("one card", "0 declines").
Anything else = ungrounded: the explainer retries once, then shows the answer with a warning naming those numbers.
"""

from __future__ import annotations

import re

NUMBER = re.compile(r"(?<![A-Za-z_])-?\d[\d,]*(?:\.\d+)?%?")
ALWAYS_OK = {0.0, 1.0}
WORD = re.compile(r"[\w:-]+")


def _ids_in(text: str) -> set[str]:
    """Ids and codes in a text: long words mixing letters and digits. Also the id behind a "txn:" prefix."""
    ids = set()
    for w in WORD.findall(text):
        w = w.strip(":-")
        for part in (w, *w.split(":")):
            if len(part) >= 6 and re.search(r"[A-Za-z]", part) and re.search(r"\d", part):
                ids.add(part)
    return ids


def _without(text: str, ids: set[str]) -> str:
    for i in sorted(ids, key=len, reverse=True):       # longest first: "txn:<id>" before "<id>"
        text = re.sub(rf"(?<![\w-]){re.escape(i)}(?![\w-])", " ", text)
    return text


def _leaves(value):
    """Every number and string inside a JSON-like result."""
    if isinstance(value, dict):
        value = list(value.values())
    if isinstance(value, (list, tuple)):
        for v in value:
            yield from _leaves(v)
    elif isinstance(value, (int, float, str)) and not isinstance(value, bool):
        yield value


def _value(token: str) -> float:
    return float(token.rstrip("%").replace(",", ""))


def _matches(token: str, sources: list[float]) -> bool:
    digits = token.rstrip("%")
    d = len(digits.split(".")[1]) if "." in digits else 0
    return any(round(abs(s), d) == abs(_value(token)) for s in sources)


def ungrounded(answer: str, results: list, question: str = "") -> list[str]:
    """Numbers in `answer` that no result supports (ids named in the question may be quoted too)."""
    leaves = list(_leaves(results))
    texts = [v for v in leaves if isinstance(v, str)]
    ids = set().union(_ids_in(question), *(_ids_in(t) for t in texts))
    in_text = [m for t in texts for m in NUMBER.findall(_without(t, _ids_in(t)))]

    plain = [float(v) for v in leaves if not isinstance(v, str)] + [_value(m) for m in in_text]
    # a count or a day of the month must not back a percentage: only ratios (floats) and written percentages do
    percents = [v * 100 for v in leaves if isinstance(v, float)] + [_value(m) for m in in_text if m.endswith("%")]

    bad = []
    for token in NUMBER.findall(_without(answer, ids)):
        is_pct = token.endswith("%")
        if not is_pct and _value(token) in ALWAYS_OK:
            continue
        if not _matches(token, percents if is_pct else plain):
            bad.append(token)
    return bad


RELIABILITY = re.compile(r"\b(reliab\w*|accura\w*|precis\w*|trustworth\w*|dependab\w*|track record|"
                         r"(usually|often) (right|correct)|rarely wrong|(right|correct) (about |around |roughly )?\d)"
                         r"|% of the time", re.I)


def reliability_claims(answer: str) -> list[str]:
    """Sentences where the model judges how reliable a rule is. It must not: it doesn't get the figure, and
    explain() adds the measured track record itself (#123)."""
    return [s.strip() for s in re.split(r"(?<=[.!?])\s+", answer) if RELIABILITY.search(s)]
