"""A house rule next to the built-in ones: every call must be retried at most twice."""

from _common import make_chaos
from wisen_sparkchaos import Experiment, ResilienceCategory, RetryPolicy, ServiceFault, Severity
from wisen_sparkchaos.rules import Rule, register_rule

register_rule(
    Rule(
        "ORG001", "Too many retries for our gateway", ResilienceCategory.DEPENDENCY, Severity.HIGH,
        lambda f: f.value("max_call_attempts") > 3,
        lambda f: f"{f.value('max_call_attempts'):.0f} attempts, the gateway allows 3",
        impact="The gateway blocks clients that exceed the limit.",
        remediation="Use RetryPolicy(max_attempts=3).",
        validation="Repeat the experiment.",
        needs=("max_call_attempts",),
    )
)  # fmt: skip
retry = RetryPolicy(max_attempts=6, initial_delay=0.01)
experiment = Experiment(
    "gateway", lambda ctx: retry.run(lambda: ctx.call("gw", lambda: 1)), ServiceFault(target="gw", failures=4)
)
result = make_chaos().run(experiment, approved=True)
print([(f.rule_id, f.message) for f in result.findings])
assert "ORG001" in {f.rule_id for f in result.findings}
