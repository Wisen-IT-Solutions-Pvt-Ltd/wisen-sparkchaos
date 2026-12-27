"""The payment succeeds but its response is lost. A plain retry charges twice; an idempotency key does not."""

from _common import make_chaos
from wisen_sparkchaos import Experiment, RetryPolicy, ServiceFault, SteadyState

retry = RetryPolicy(max_attempts=3, initial_delay=0.02)


def job(use_key):
    def workload(ctx):
        processed = set()

        def charge():
            if use_key and "order-1" in processed:
                return "already charged"
            processed.add("order-1")
            ctx.side_effect("order-1", "payments")
            return "charged"

        retry.run(lambda: ctx.call("payments", charge), sleep=ctx.sleep)

    return workload


chaos = make_chaos()
expect = SteadyState(job_completes=True, max_duplicate_side_effects=0)
fault = ServiceFault(target="payments", mode="response_lost")
plain = chaos.run(Experiment("charge-plain", job(False), fault, expect), approved=True)
keyed = chaos.run(Experiment("charge-with-key", job(True), fault, expect), approved=True)
print("plain:", plain.verdict.value, "- charged again", plain.metric("duplicate_side_effects"), "time(s)")
print("with key:", keyed.verdict.value)
assert plain.verdict == "failed" and keyed.passed
