"""Run several experiments, score the result, and see which kinds of failure were never tested."""

import tempfile
from pathlib import Path

from _common import make_chaos
from wisen_sparkchaos import Experiment, InterruptionFault, RetryPolicy, ServiceFault, SteadyState, StorageFault

retry = RetryPolicy(max_attempts=3, initial_delay=0.02)


def job(ctx):
    rows = retry.run(lambda: ctx.call("source-api", lambda: [1, 2, 3]), sleep=ctx.sleep)
    ctx.boundary("before-write")
    ctx.call("report-store", lambda: None, operation="write")  # not retried: a weak spot
    return rows


completes = SteadyState(job_completes=True, output_equivalent=True)
campaign = make_chaos().campaign(
    "nightly-report",
    [
        Experiment("source-timeout", job, ServiceFault(target="source-api", mode="timeout"), completes),
        Experiment("store-disk-full", job, StorageFault(target="report-store", mode="disk_full"), completes),
        Experiment("driver-restart", job, InterruptionFault(target="before-write"), SteadyState(recovers=True)),
    ],
)
report = campaign.run(approved=True)
report.summary()
score = report.score()
print(f"score {score.overall}, based on {score.coverage:.0%} of the categories; untested: {', '.join(score.untested[:4])}, ...")
for risk in report.risks()[:3]:
    print(risk.severity.value, risk.id, risk.description)
print("written:", report.export(Path(tempfile.mkdtemp()) / "campaign.html").name)
assert report.verdict == "failed"
