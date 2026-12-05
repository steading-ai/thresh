# Architecture decision records

Each ADR records one decision, its context, the alternatives rejected and the consequences. `docs/architecture.md` summarizes them all on one page.

| ADR | Decision | Status |
|---|---|---|
| [0001](0001-dynamodb-system-of-record.md) | DynamoDB as system of record | accepted |
| [0002](0002-execution-model.md) | Execution model | accepted |
| [0003](0003-events-and-deadlines.md) | Events and deadlines | accepted |
| [0004](0004-credentials-and-isolation.md) | Credentials and isolation | accepted |
| [0005](0005-capacity-and-scheduling.md) | Capacity and scheduling | accepted |
| [0006](0006-ingress-and-native-api.md) | Ingress and native API | accepted |
| [0007](0007-local-emulation.md) | Local emulation | accepted |
| [0008](0008-log-storage.md) | Log storage | accepted |
| [0009](0009-packaging-and-deployment.md) | Packaging and deployment | accepted |

A planned ADR is written at `docs/adr/NNNN-<slug>.md`, and its row here then links to it and records its status.
