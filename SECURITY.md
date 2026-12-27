# Security policy

## Supported versions

Security fixes are made for the latest released version.

## Reporting a vulnerability

Please do **not** open a public issue. Email **info@wisenitsolutions.com** with a description of the problem, the steps
to reproduce it, and the versions of wisen-sparkchaos, Python and Spark. We aim to acknowledge reports within three
working days.

## Of particular interest

- A way to run a fault without approval, outside the approved limits or in a production environment.
- An experiment file, campaign file, history export or AI answer that leads to code execution, to file access outside the
  run directory, or to unbounded use of memory, disk or time.
- Cleanup that is reported as verified although something was left behind, or that touches a process or file that the
  experiment did not create.
- Secrets that survive redaction in results, reports, the history, webhook messages or AI requests.
- Bypasses of the dashboard's token, Host header check or Content Security Policy.

## Not vulnerabilities by design

- **Workloads and plugins are your code** and run with your permissions. They are not sandboxed. The same holds for the
  module given to `--workloads` and for `pyspark` itself.
- **Safety checks protect against mistakes, not against the person running the program.** Someone who can run Python in the
  process can also kill processes without this package.
- **Redaction is pattern based.** A secret with an unusual name or shape can survive. Reports of missed patterns are welcome.
- **Checksums in history exports** detect damage. They do not prove who wrote the file.
