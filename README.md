# ClosingThreads API

ClosingThreads' local signal and workflow API. The primary Go orchestrator
discovers the repository's Python agents, assesses communication signals,
recognizes transaction flows, and exposes recommend-only workflow operations.

The API never executes a recommended business workflow automatically.

## Run locally

```sh
./run-local.sh
```

The watcher builds and tests `services/orchestrator`, starts its web UI and API,
and rebuilds when relevant source files change. See
[services/orchestrator/README.md](services/orchestrator/README.md) for the API
surface and environment settings.

## Verify

```sh
cd services/orchestrator
go test ./...
```

## License

Copyright (c) 2026 Colin Knapp, colinknapp.com. All rights reserved. This is
proprietary software; see [LICENSE](LICENSE).
