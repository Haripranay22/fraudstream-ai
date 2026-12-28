"""Demo mode only: a scripted stand-in for the OpenAI client, so `make app-demo` / `make api-demo` can show the
whole explain flow without a key. The answers are fixed text, but they go through the real pipeline: the same
lookups, the same number check and the same code-written track record. The page labels them as scripted."""

from __future__ import annotations

from types import SimpleNamespace as NS

from explainer.demo_data import ALERTS

ANSWERS = {
    ALERTS[0]["alert_id"]: "Declined for impossible travel. This in-store fuel purchase of $64.80 happened 1,507 km "
                           "from the card's previous in-store purchase, which implies a speed of about 1,943 km/h, "
                           "far above what any flight allows. A cloned card being used in another city is the likely "
                           "story. Check whether the customer is travelling before reissuing the card.",
    ALERTS[1]["alert_id"]: "Step-up for velocity. The card made 6 transactions in the rule's short window; this "
                           "digital-goods purchase of $16.33 tipped it over the limit. The amount itself is normal "
                           "for this customer, so a burst of small online buys from a stolen card is the concern. A "
                           "one-time passcode lets a real customer through quickly.",
    ALERTS[2]["alert_id"]: "Review for an unusual amount. $2,412.50 at an electronics store is 7.4x this customer's "
                           "usual electronics spend of $326.01. Big one-off purchases are often genuine, so this goes "
                           "to an analyst instead of being declined.",
    ALERTS[3]["alert_id"]: "Declined for card testing. The card made 4 small charges like this $1.50 donation, and "
                           "2 of them were declined. Small probes with declines are how fraudsters check a stolen "
                           "card before a bigger purchase.",
    ALERTS[4]["alert_id"]: "Merchant review for card testing. 11 different cards made small charges at merch_00082 "
                           "and 73% of them were declined, the signature of a bot testing a list of stolen cards. "
                           "The cards involved should be flagged.",
}


class ScriptedClient:
    """Same call shape as openai.OpenAI().chat.completions.create; answers straight away, no tool calls."""

    def __init__(self):
        self.chat = NS(completions=NS(create=self.create))

    def create(self, **kw):
        asked = kw["messages"][1]["content"]
        alert_id = next((a for a in ANSWERS if a in asked), None)
        text = ANSWERS.get(alert_id, "No scripted answer for this alert in demo mode.")
        return NS(choices=[NS(message=NS(content=text, tool_calls=None))])

