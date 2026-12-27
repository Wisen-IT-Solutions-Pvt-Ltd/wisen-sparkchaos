"""Interrupt a job after a checkpoint, damage the checkpoint, restart. Does the job notice the damage?"""

from _common import make_chaos
from wisen_sparkchaos import CheckpointFault, Experiment, SteadyState


def job(ctx):
    cleaned = ctx.checkpoint("cleaned", lambda: [x * 2 for x in range(1000)])  # writes a completion marker last
    ctx.boundary("after-cleaning")
    return sum(cleaned)


chaos = make_chaos()
for mode in ("intact", "missing", "truncated", "incomplete"):
    fault = CheckpointFault(artifact="cleaned", boundary="after-cleaning", mode=mode)
    expect = SteadyState(recovers=True, output_equivalent=True)
    result = chaos.run(Experiment(f"checkpoint-{mode}", job, fault, expect), approved=True)
    print(f"{mode:11} {result.verdict.value}: checkpoint was {result.checkpoints['cleaned']}")
    result.assert_hypotheses_passed()
