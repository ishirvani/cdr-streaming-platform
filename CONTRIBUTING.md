# Team workflow

1. Clone the private repository and switch to your assigned branch.
2. Before starting a task, fetch and merge the latest `origin/develop` into your branch. Resolve conflicts with the owner of the affected path.
3. Keep changes scoped to your folders. Shared contracts and Compose changes require coordination.
4. Commit with a task ID, e.g. `ING-03: configure Kafka topics`.
5. Push your branch and open a Pull Request targeting `develop`. Include task ID, test command, actual result, and evidence reference. Do not include private data or secrets.
6. After review and integration tests, the lead opens a PR from `develop` to `main`. No direct pushes to `main` or `develop` by team convention; enforce via GitHub rules if supported.
7. Keep the assigned branch after merging; do not delete it automatically. Prefer merge commits for long-lived team branches, and sync with `develop` before the next task.
8. Record commit SHA, actual results and evidence in your assigned Google Docs report. A commit alone does not mean the task is approved.

Use synthetic fixtures only in Git. Do not commit raw CDR, credentials, personal information, or large artifacts.
