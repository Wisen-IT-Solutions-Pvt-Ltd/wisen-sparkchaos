"""The diagnostic rules name what is wrong with a retry loop: no pause, and permanent errors are retried."""

from _common import make_chaos
from wisen_sparkchaos import Experiment, ServiceFault, SteadyState


def eager_client(ctx):
    for _ in range(20):
        try:
            return ctx.call("crm", lambda: "ok")
        except Exception:  # catches everything and tries again at once
            continue
    raise RuntimeError("crm is down")


chaos = make_chaos()
for mode in ("rate_limited", "auth_failure"):
    fault = ServiceFault(target="crm", mode=mode, failures=12)
    result = chaos.run(Experiment(f"crm-{mode}", eager_client, fault, SteadyState(max_call_attempts=5)), approved=True)
    print(mode, result.verdict.value, [f"{f.rule_id} {f.name}" for f in result.findings])
    assert result.verdict == "failed"
