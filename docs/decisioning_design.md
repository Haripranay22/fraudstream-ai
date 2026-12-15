# Final decisioning design: "champion rules, challenger model, one cost gate"

Status: **proposed, awaiting the owner's approval** (PROGRESS #118). Agreed after a three-round debate between five
fintech roles: Head of Fraud Strategy, CX & Payments Product, Head of Fraud DS/ML, Model Risk & Compliance,
Fraud Operations. Final vote: **5 of 5 accept**, each with one amendment (all folded in below, marked ▲).

## The design

1. **One metric decides.** Expected $ cost (#62) within the four limits (interventions ≤ 3%, review ≤ 1%,
   decline precision ≥ 50%, step-up ≤ 5 false alarms per fraud). Every threshold or promotion is checked on a
   sensitivity grid (step-up stops 50 / 65 / 80 / 95% of fraud × false decline $25 / $50) and ships only if it
   still wins at the worst corner (50%, $50). The 80% step-up rate (#93) stays labelled "assumed".
2. **Evidence hygiene.** Thresholds are set on train + validation days only. Promotions are judged on an
   out-of-time holdout that nothing was tuned on: extend the simulation from 42 to 56 days, days 43–56.
   ▲ Each holdout window decides **one** gate. A failed candidate can't be re-tuned and retested on the same days;
   every later gate gets newly simulated days (the generator makes this free). Results on noisy **and** true
   labels, with a bootstrap range across days.
3. **v1 actions: rules are the decision of record.**
   - Decline: card-test probe only (plus any rule whose precision lower bound on the holdout is ≥ 50%).
   - Step-up: velocity, impossible travel, and the other rules with v2 thresholds.
   - ▲ A rule routed to step-up must on its own stay ≤ 5 false alarms per fraud on validation days, or it is
     demoted to a model feature and reason context only (card-test follow-up at 16% is ~5.25 today).
   - The model stays in shadow; its step-up band is re-cut on validation days.
   - ▲ The shadow score already **ranks the review queue** (internal, no customer effect); fallback without a
     score: rule hit × amount.
4. **Promotion gate (phase 2).** The model goes live for **escalation only** (allow → step-up / review;
   final action = max(rule, model)), first on a simulated 10% of cards (hash of card_id), only if it beats
   rules v2 on the holdout at the worst corner, within every limit, with a per-pattern breakdown. In shadow it
   logs "would have de-escalated" on weak-rule hits. De-escalation (weak rules only, never a probe decline,
   logged as `model_override_low_score`, sampled for audit), model declines, and "the model sets the bands"
   each need their own later gate.
5. **Ops.** Review queue hard cap 6 cases/day, ranked by expected loss (score × amount + $15); merchant
   card-testing = one case per merchant; one slot/day = random audit of an allowed txn.
6. **Labels.** Training labels = matured `fraud.labels` (chargeback-style, with a maturity window). Analyst
   dispositions are evaluation-only; random-audit dispositions estimate label noise and missed fraud (incl.
   account takeover), never primary training labels: training on what we chose to work teaches the model our
   queue, not the fraud.
7. **Governance.** Every threshold/model change = a PROGRESS entry (change, evidence, approver = owner,
   challenger) + a `rules_version` / `model_version` bump. Weekly monitoring: per-reason precision on matured
   labels, PSI drift, intervention caps, $ caught, ▲ and repeat friction: the share of good customers stepped up
   2+ times in 30 days, with a cap. A breach → automatic rollback to the last approved version.
8. **LLM.** Analyst-only, never decides. An answer failing the number check gets one retry, then is **blocked**:
   "can't answer with supported numbers" + the raw SQL table. Each answer is logged with the query ids it used.
9. **Account takeover.** Reported as 0% caught and tracked as its own KPI ($ lost to ATO). The fix
   (device / credential-change signals) is roadmap and goes through the same gate. No rule fitted to the
   synthetic pattern.

## How the debate moved

| Dispute | Round 1 | Agreed |
|---|---|---|
| Velocity (exactly 50%) declines? | Strategy yes; CX, MRM, Ops no | No: 50% on noisy, partly in-sample labels has no margin |
| Promote the model now? | Strategy, Ops now; ML, MRM after a fair test; CX 10% ramp | After beating rules v2 on an untouched window, escalation only, 10% ramp |
| Architecture | max(rule, model) / model sets bands / rules of record | Rules of record + model escalates; "model sets bands" is the end state |
| Dispositions train the model? | Ops yes; others no | No (selection bias); audit sample estimates noise |
| Random-audit slot | Ops only | All five |
| LLM failing the check | flag + retry | Block after one retry |

Most persuasive arguments: "a limit waived the first time it binds is not a control" (MRM, moved Strategy, CX and
Ops off promoting now), the selection-bias loop (ML, moved Ops), and the random audit (Ops, moved ML).

## Risks every role flagged

- **Prevalence.** All numbers come from 1.5% synthetic fraud; real is 0.1–0.2%. Precision of every rule and model
  band would fall several-fold, and the ≥ 50% decline gate could leave almost nothing able to decline. The savings
  show how to *judge* the design, not how it performs on real traffic.
- **Assumed rates.** Step-up stop and abandonment rates are unmeasured.
- **Friction.** Weak rules on step-up put most friction on good customers, close to the 5:1 limit.
- **Random audit at this volume.** ~14 audits on a 14-day holdout ≈ under one expected fraud: it is the right
  process, not evidence here.
