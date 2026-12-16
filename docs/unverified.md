# Not verified yet

What this agent has not been proven to do, and the event that should prove it.
Each row is an open issue carrying a `verify:<trigger>` label; the issue holds
the detail and the definition of done. When the trigger arrives, do the check,
close the issue, and delete its row. `unverified_test.go` keeps every row tied
to an issue and a known trigger.

List the open ones: `gh issue list --label verify:on-deploy` (or any trigger).

| Trigger | What is not verified | Issue |
| --- | --- | --- |
| `on-deploy` | A deployed service on a cell: manifests applied, an admitted call in a container, the probes, both ports through the mesh | [#9](https://github.com/codefly-dev/service-python-connect/issues/9) |
| `on-browser` | CORS from a real browser on a listed origin | [#10](https://github.com/codefly-dev/service-python-connect/issues/10) |
| `on-generate` | Regenerating the stubs produces no diff against the committed ones (the gate skips `sync-drift`) | [#11](https://github.com/codefly-dev/service-python-connect/issues/11) |
| `on-release` | Whether to ship a Linux arm64 build | [#12](https://github.com/codefly-dev/service-python-connect/issues/12) |
| `on-mesh` | Remove the in-service hop admission once admission moves to the mesh | [#13](https://github.com/codefly-dev/service-python-connect/issues/13) |
