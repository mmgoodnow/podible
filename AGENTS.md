# AGENTS.md instructions for /Users/mmgoodnow/src/podible

- prefix all branches with `mg-`
- always commit and push completed changes by default
- do not deploy manually; CD handles production deploys after pushes
- Before each commit, stage the intended tree and run `bun run acceptance` without changing the checkout during the run. History pins the result to that exact tree. Keep requirement checks current; mark replacement proof only after exercising the shared production path.
- On `mg-stage-1-integration`, commit and push intermediate checkpoints even when checks fail or subsystems are absent. Report the actual results and outstanding gaps in the commit. Keep all checks running. The [integration policy](docs/engine-adoption.md#integration-branch-policy) keeps incomplete work off `main`.
