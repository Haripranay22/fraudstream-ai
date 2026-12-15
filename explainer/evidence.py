"""5.04 plain-English evidence per reason code, straight from the alert's own numbers (no LLM) (#111)."""

from __future__ import annotations

import json

from streaming.rules_core import DEFAULT

REASON_NAMES = {
    "VEL_5_IN_10M": "Too many transactions, too fast",
    "IMPOSSIBLE_TRAVEL": "Impossible travel",
    "AMOUNT_5X_NORM": "Unusually large amount",
    "CARD_TEST_PROBE": "Card testing (small probe charges)",
    "CARD_TEST_FOLLOWUP": "Card recently tested",
    "CARD_TEST_MERCHANT": "Many cards probed at one merchant",
}
ACTION_LABEL = {"decline": "🔴 Decline", "step_up": "🟠 Step-up", "review": "🟡 Review", "allow": "🟢 Allow"}
MCC_NAMES = {"5411": "grocery", "5541": "fuel", "5812": "restaurants", "4111": "transit", "5311": "department store",
             "5732": "electronics", "4511": "airlines", "5815": "digital goods", "8398": "donations"}


def reasons_of(value) -> list[str]:
    """Snowflake returns ARRAY columns as JSON text."""
    if value is None:
        return []
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return [value]
    return list(value)


def _n(x, fmt="{:,.0f}"):
    return fmt.format(float(x)) if x is not None else "?"


def evidence(d: dict) -> list[tuple[str, str]]:
    """(reason name, one sentence with the numbers that triggered it) for each reason code on the alert."""
    c, out = DEFAULT, []
    for r in reasons_of(d.get("reasons")):
        if r == "VEL_5_IN_10M":
            line = (f"{_n(d.get('card_txns_10m'))} transactions on this card within {c.velocity_window_s / 60:g} minutes "
                    f"(rule: {c.velocity_count} or more).")
        elif r == "IMPOSSIBLE_TRAVEL":
            gap_min = (d.get("travel_gap_s") or 0) / 60
            speed = d.get("travel_kmh")
            line = (f"{_n(d.get('travel_km'))} km from the card's previous in-store purchase, {gap_min:,.0f} min earlier"
                    + (f" → {_n(speed)} km/h" if speed is not None else " → at the same moment")
                    + f" (rule: over {c.travel_max_kmh:,.0f} km/h and at least {c.travel_min_km:,.0f} km).")
        elif r == "AMOUNT_5X_NORM":
            who = "this customer's" if d.get("baseline_source") == "customer" else "all customers'"
            cat = MCC_NAMES.get(str(d.get("mcc")), "this category")
            line = (f"${_n(d.get('amount'), '{:,.2f}')} is {_n(d.get('amount_ratio'), '{:,.1f}')}× {who} usual "
                    f"{cat} spend of ${_n(d.get('baseline_mean'), '{:,.2f}')} (rule: {c.spike_ratio:g}× or more).")
        elif r == "CARD_TEST_PROBE":
            line = (f"{_n(d.get('card_probes_10m'))} charges of ${c.probe_max_amount:g} or less within {c.probe_window_s / 60:g} minutes, "
                    f"{_n(d.get('card_probe_declines_10m'))} declined (rule: {c.probe_count}+ with a decline).")
        elif r == "CARD_TEST_FOLLOWUP":
            line = f"This card was flagged for card testing in the previous {c.tested_flag_s / 3600:.0f} hours."
        elif r == "CARD_TEST_MERCHANT":
            share = d.get("decline_share")
            line = (f"{_n(d.get('distinct_cards'))} different cards made small charges here within {c.merchant_window_s / 60:g} minutes"
                    + (f", {share:.0%} declined" if share is not None else "")
                    + f" (rule: {c.merchant_cards}+ cards, {c.merchant_min_decline_share:.0%}+ declined).")
        else:
            line = "No details available for this reason code."
        out.append((REASON_NAMES.get(r, r), line))
    return out
