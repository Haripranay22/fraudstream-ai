"""A 1k-customer config for plumbing tests (producer, consumer check, entities) (#57).

The real config has 10k customers so each fraud pattern has enough positives to evaluate.
These tests check mechanics, not fraud statistics, so a 10x smaller world is enough and keeps
the suite fast. Realism and anti-shortcut checks (test_patterns.py) still use the real config.
"""

import copy

from generator.entities import load_config

SMALL_CUSTOMERS = 1000


def small_world_config() -> dict:
    cfg = copy.deepcopy(load_config())
    cfg["counts"]["customers"] = SMALL_CUSTOMERS
    return cfg
