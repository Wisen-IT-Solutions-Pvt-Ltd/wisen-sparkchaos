"""CI configuration templates. They run a campaign of synthetic faults and publish the JUnit report."""

from __future__ import annotations

from .exceptions import ConfigurationError

_RUN = "sparkchaos campaigns run {campaign} --workloads {module} --master 'local[2,4]' --approve --report chaos.xml --report chaos.html"

_TEMPLATES: dict[str, tuple[str, str]] = {
    "github": (
        ".github/workflows/resilience.yml",
        """name: Resilience
on: [pull_request]
permissions:
  contents: read
jobs:
  chaos:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with:
          python-version: "3.12"
      - uses: actions/setup-java@v4
        with:
          distribution: temurin
          java-version: "17"
      - run: pip install "wisen-sparkchaos[spark,arrow]"
      - run: {run}
      - uses: actions/upload-artifact@v4
        if: always()
        with:
          name: resilience-report
          path: chaos.*
""",
    ),
    "gitlab": (
        ".gitlab-ci.yml",
        """resilience:
  image: python:3.12
  before_script:
    - apt-get update && apt-get install -y default-jre-headless
    - pip install "wisen-sparkchaos[spark,arrow]"
  script:
    - {run}
  artifacts:
    when: always
    paths: [chaos.html]
    reports:
      junit: chaos.xml
""",
    ),
    "jenkins": (
        "Jenkinsfile",
        """pipeline {{
  agent any
  stages {{
    stage('Resilience') {{
      steps {{
        sh 'pip install "wisen-sparkchaos[spark,arrow]"'
        sh "{run}"
      }}
    }}
  }}
  post {{ always {{ junit 'chaos.xml'; archiveArtifacts 'chaos.html' }} }}
}}
""",
    ),
    "azure": (
        "azure-pipelines.yml",
        """pool:
  vmImage: ubuntu-latest
steps:
  - task: UsePythonVersion@0
    inputs:
      versionSpec: "3.12"
  - script: pip install "wisen-sparkchaos[spark,arrow]"
  - script: {run}
  - task: PublishTestResults@2
    condition: always()
    inputs:
      testResultsFiles: chaos.xml
""",
    ),
}


def ci_template(system: str, campaign: str = "chaos/campaign.yaml", module: str = "chaos_workloads") -> tuple[str, str]:
    """Return the conventional file name and the content. No credentials are needed or referenced."""
    if system not in _TEMPLATES:
        raise ConfigurationError(f"no template for {system!r}; available: {', '.join(sorted(_TEMPLATES))}")
    if not all(c.isalnum() or c in "._-/" for c in campaign + module):
        raise ConfigurationError("campaign and module may contain letters, digits and . _ - /")
    path, text = _TEMPLATES[system]
    run = _RUN.format(campaign=campaign, module=module)
    return path, text.format(run=run)
