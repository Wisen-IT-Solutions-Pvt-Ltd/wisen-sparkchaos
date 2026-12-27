"""Check recovery time and recovery point objectives against what was measured."""

import time

from _common import make_chaos
from wisen_sparkchaos import Experiment, InterruptionFault, RecoveryObjectives, SteadyState


def job(ctx):
    ctx.record_recovery_point(time.time() - 30)  # the newest event that is safely stored is 30 seconds old
    ctx.boundary("before-publish")
    return "published"


chaos = make_chaos()
result = chaos.run(
    Experiment("restart", job, InterruptionFault(target="before-publish"), SteadyState(recovers=True)), approved=True
)
met = chaos.evaluate_recovery(result, RecoveryObjectives(rto_seconds=60, rpo_seconds=300))
met.summary()
missed = chaos.evaluate_recovery(result, RecoveryObjectives(rpo_seconds=10))
assert met.compliant and not missed.compliant
