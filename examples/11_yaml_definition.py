"""An experiment as reviewable YAML. The file names a registered workload; it cannot contain code."""

import tempfile
from pathlib import Path

from _common import make_chaos
from wisen_sparkchaos import register_workload
from wisen_sparkchaos.exceptions import ConfigurationError

DEFINITION = """
experiment:
  name: orders-service-slow
  tags: [ci]
workload:
  reference: orders
hypothesis:
  job_completes: true
  output_equivalent: true
fault:
  type: service
  target: orders-api
  mode: latency
  latency_seconds: 0.2
"""


@register_workload("orders")
def orders(ctx):
    return ctx.call("orders-api", lambda: [1, 2, 3])


chaos = make_chaos()
path = Path(tempfile.mkdtemp()) / "orders.yaml"
path.write_text(DEFINITION)
chaos.run(path, approved=True).assert_hypotheses_passed()

path.write_text(DEFINITION + "command: rm -rf /\n")
try:
    chaos.plan(path)
except ConfigurationError as error:
    print("rejected:", error)
else:
    raise SystemExit("unknown sections must be rejected")
