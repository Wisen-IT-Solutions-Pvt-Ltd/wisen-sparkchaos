"""Kill a real driver process halfway and check that a restart resumes. Needs the 'pressure' extra (psutil)."""

import sys
import tempfile
from pathlib import Path

from _common import make_chaos
from wisen_sparkchaos import DriverKill, Experiment, SteadyState, driver_workload

script = Path(tempfile.mkdtemp()) / "pipeline.py"
script.write_text(
    """
import os, pathlib, time
work = pathlib.Path(os.environ["SPARKCHAOS_ARTIFACTS"])
extract = work / "extract.txt"
if not extract.exists():
    extract.write_text("40")
first_time = not (work / "extracted").exists()
(work / "extracted").touch()          # the fault waits for this marker file
if first_time:
    time.sleep(2)
(work / "total.txt").write_text(str(int(extract.read_text()) + 2))
"""
)
workload = driver_workload([sys.executable, str(script)], lambda work: (work / "total.txt").read_text())
chaos = make_chaos(allow_environment_faults=True)  # kills a process, so it is off by default
experiment = Experiment(
    "driver-kill", workload, DriverKill(marker="extracted"), SteadyState(recovers=True, output_equivalent=True)
)
result = chaos.run(experiment, approved=True)
result.summary()
result.assert_hypotheses_passed()
