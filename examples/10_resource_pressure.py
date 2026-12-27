"""Bounded CPU load next to a job. The environment has to be confirmed by name."""

from _common import make_chaos
from wisen_sparkchaos import Experiment, ResourcePressure, SteadyState

chaos = make_chaos(allow_environment_faults=True, max_cpu_workers=1)
fault = ResourcePressure(resource="cpu", workers=1, intensity=0.5, duration_seconds=10)
experiment = Experiment("cpu", lambda ctx: sum(i * i for i in range(500_000)), fault, SteadyState(output_equivalent=True))
plan = chaos.plan(experiment)
result = chaos.execute(plan, chaos.approve(plan, "example", confirm_environment="local-test"))
result.show_cleanup_status()  # the helper process is gone
result.assert_hypotheses_passed()
result.assert_cleanup_complete()
