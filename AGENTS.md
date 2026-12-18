# AGENTS.md instructions for /Users/mmgoodnow/src/podible

- prefix all branches with `mg-`
- always commit and push completed changes by default
- do not deploy manually; CD handles production deploys after pushes
- Before each commit, stage the intended tree and run `bun run acceptance` without changing the checkout during the run. History pins the result to that exact tree. Keep requirement checks current; mark replacement proof only after exercising the shared production path.
