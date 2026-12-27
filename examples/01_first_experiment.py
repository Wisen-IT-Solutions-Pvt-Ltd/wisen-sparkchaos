"""A service refuses two connections. Does the job still produce the same result? (No Spark needed.)"""

from _common import make_chaos
from wisen_sparkchaos import Experiment, RetryPolicy, ServiceFault, SteadyState

retry = RetryPolicy(max_attempts=4, initial_delay=0.05)


def daily_revenue(ctx):
    rates = retry.run(lambda: ctx.call("rates-api", lambda: {"EUR": 1.1, "USD": 1.0}), sleep=ctx.sleep)
    return round(200 * rates["EUR"] + 50 * rates["USD"], 2)


experiment = Experiment(
    "rates-api-outage",
    daily_revenue,
    ServiceFault(target="rates-api", mode="unavailable", failures=2),
    SteadyState(job_completes=True, output_equivalent=True, max_call_attempts=3),
)
chaos = make_chaos()
plan = chaos.plan(experiment)
plan.preview()  # targets, blast radius and safety checks; nothing has run yet
result = chaos.execute(plan, chaos.approve(plan, "example"))
result.summary()
result.assert_hypotheses_passed()
result.assert_cleanup_complete()
