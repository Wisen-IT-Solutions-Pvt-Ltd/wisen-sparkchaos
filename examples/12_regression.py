"""Compare two releases: someone removed the retry, and the comparison shows it."""

from _common import make_chaos
from wisen_sparkchaos import Experiment, RetryPolicy, ServiceFault

attempts = 3


def job(ctx):
    return RetryPolicy(max_attempts=attempts, initial_delay=0.01).run(lambda: ctx.call("api", lambda: 1), sleep=ctx.sleep)


chaos = make_chaos()
experiment = Experiment("api-outage", job, ServiceFault(target="api", failures=1))
chaos.store.set_baseline("release-1", chaos.run(experiment, approved=True).id)
attempts = 1
report = chaos.compare("release-1", chaos.run(experiment, approved=True).id)
report.show_regressions()
assert report.regressed
