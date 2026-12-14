"""5.02 number check (#109): every number in an explanation must come from a query result.

A number in the answer is grounded if it matches a number in the results as written, after the rounding the answer
shows (1,943.27 -> "1,943", "1943.3"), as a percentage (0.894 -> "89%", "89.4%"), or appears inside a result value
such as an id, a date or a time ("2026-09-05", "01:09"). 0 and 1 are always allowed ("one card", "0 declines").
Anything else = ungrounded, and the explanation is not shown as-is.
"""

from __future__ import annotations

import json
import re

NUMBER = re.compile(r"(?<![A-Za-z_])-?\d[\d,]*(?:\.\d+)?%?")
ALWAYS_OK = {0.0, 1.0}


def _numbers_in(value) -> tuple[list[float], list[str]]:
    """(numeric values, string values) found anywhere in a JSON-like result."""
    nums, strs = [], []
    if isinstance(value, bool) or value is None:
        return nums, strs
    if isinstance(value, (int, float)):
        nums.append(float(value))
    elif isinstance(value, str):
        strs.append(value)
        for m in NUMBER.findall(value):
            try:
                nums.append(float(m.rstrip("%").replace(",", "")))
            except ValueError:
                pass
    elif isinstance(value, dict):
        for v in value.values():
            n, s = _numbers_in(v)
            nums += n
            strs += s
    elif isinstance(value, (list, tuple)):
        for v in value:
            n, s = _numbers_in(v)
            nums += n
            strs += s
    return nums, strs


def _decimals(token: str) -> int:
    t = token.rstrip("%")
    return len(t.split(".")[1]) if "." in t else 0


def _matches(token: str, sources: list[float]) -> bool:
    pct = token.endswith("%")
    x = float(token.rstrip("%").replace(",", ""))
    d = _decimals(token)
    for s in sources:
        for cand in ((s * 100, s) if pct else (s, abs(s))):
            if round(cand, d) == x or round(abs(cand), d) == abs(x):
                return True
    return False


def ungrounded(answer: str, results: list, question: str = "") -> list[str]:
    """Numbers in `answer` that no result (or the question itself) supports."""
    nums, strs = _numbers_in(results)
    q_nums, q_strs = _numbers_in(question)
    nums += q_nums
    strs += q_strs
    bad = []
    for token in NUMBER.findall(answer):
        clean = token.rstrip("%").replace(",", "")
        try:
            if float(clean) in ALWAYS_OK and not token.endswith("%"):
                continue
        except ValueError:
            continue
        if _matches(token, nums) or any(clean in s or token in s for s in strs):
            continue
        bad.append(token)
    return bad


def as_text(results: list) -> str:
    return json.dumps(results, default=str)


RELIABILITY = re.compile(r"\b(reliab\w*|accura\w*|precis\w*|trustworth\w*|dependab\w*|usually (right|correct)|"
                         r"often (right|correct)|rarely wrong)\b", re.I)
SENTENCE = re.compile(r"[^.!?]+[.!?]?")


def unbacked_claims(answer: str) -> list[str]:
    """Sentences that judge how reliable a rule is without quoting a number (e.g. "This rule is reliable.").
    The number check can't see these: a claim with no number has nothing to check. Allowed: a % or a ratio in the
    same sentence, or saying the figure is not available."""
    out = []
    for s in SENTENCE.findall(answer):
        if RELIABILITY.search(s) and not re.search(r"\d", s) and "not available" not in s.lower():
            out.append(s.strip())
    return out
