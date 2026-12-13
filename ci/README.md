# CI and operations — Member 04

## Workflows in this repository

- [Audit preflight](../.github/workflows/cdr-audit-preflight.yml)
- [Member01 recovery verification](../.github/workflows/cdr-member01-recovery-verify.yml)
- [API CI](../.github/workflows/cdr-member04-api-ci.yml)
- [Runner smoke](../.github/workflows/cdr-runner-smoke.yml)

API CI runs on matching pull requests, matching feature/api-ops pushes or manual dispatch. Python 3.12, dependency installation, pip check, pytest and pip-audit. [Recorded successful API run](https://github.com/ishirvani/cdr-streaming-platform/actions/runs/49057858462). A README-only change does not necessarily trigger API CI.

Local regression from repository root after installing api/requirements.txt:

```bash
python -m pip check
PYTHONPATH=api python -m pytest -v api/tests
```

## Operational boundaries

API CI is not image-build CI or automated production CD. Review actual workflow runs, job conclusions and logs before declaring success. Never run a recovery or deployment workflow against shared infrastructure without checking its inputs, permissions and target. Keep runner credentials and service secrets outside Git.

Recorded runtime image scan reported zero Critical and 47 High findings; zero Critical is not risk acceptance. Remaining findings require triage, remediation or documented exception. Dedicated Batch CI, automated image build/CD, full Lag/Prometheus monitoring and Standard end-to-end acceptance remain open. See [Kubernetes](../k8s/README.md) and [server-ops repository](https://github.com/ishirvani/cdr-server-ops).
