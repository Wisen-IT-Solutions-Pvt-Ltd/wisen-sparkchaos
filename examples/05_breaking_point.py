"""Search for the longest outage that a retry policy survives."""

from _common import make_chaos
from wisen_sparkchaos import Experiment, RetryPolicy, ServiceFault, SteadyState

retry = RetryPolicy(max_attempts=5, initial_delay=0.01)


def job(ctx):
    return retry.run(lambda: ctx.call("warehouse", lambda: 1), sleep=ctx.sleep)


experiment = Experiment("outage", job, ServiceFault(target="warehouse"), SteadyState(job_completes=True))
report = make_chaos().find_tolerance(experiment, "failures", 1, 20, approved=True)
print(f"survives {report.survives:.0f} failures in a row, breaks at {report.fails:.0f}")
assert (report.survives, report.fails) == (4, 5)
