# The Durable Task gRPC Sidecar Protocol: A Backend Implementer's Guide

This guide covers two things:

1. **Part I: Protocol reference.** How the `TaskHubSidecarService` gRPC protocol works, written for someone building a new backend (a "sidecar") that Durable Task SDK clients and workers can connect to.
2. **Part II: Proposed architecture.** A design for a backend built on a document database that offers single-document atomic writes, optimistic concurrency, a change/event stream for CRUD operations, and large payloads stored as file-system references.

The reference implementation used throughout is the in-process test host in this repository ([src/InProcessTestHost/Sidecar](../src/InProcessTestHost/Sidecar)). Where the test host simplifies or skips something a production backend must do, this guide says so.

**Sources**

| Source | What it gives you |
| --- | --- |
| [src/Grpc/orchestrator_service.proto](../src/Grpc/orchestrator_service.proto) | The wire contract (vendored from [microsoft/durabletask-protobuf](https://github.com/microsoft/durabletask-protobuf), see [versions.txt](../src/Grpc/versions.txt)) |
| [src/Grpc/durable-task-scheduler/large_payload_purge.proto](../src/Grpc/durable-task-scheduler/large_payload_purge.proto) | Optional contract for purging externalized payloads |
| [TaskHubGrpcServer.cs](../src/InProcessTestHost/Sidecar/Grpc/TaskHubGrpcServer.cs) | Server-side RPC handling in the test host |
| [TaskOrchestrationDispatcher.cs](../src/InProcessTestHost/Sidecar/Dispatcher/TaskOrchestrationDispatcher.cs) | How orchestrator actions turn into history events and messages |
| [InMemoryOrchestrationService.cs](../src/InProcessTestHost/Sidecar/InMemoryOrchestrationService.cs) | Instance store, message delivery, ready-to-run queue |
| [GrpcDurableTaskWorker.Processor.cs](../src/Worker/Grpc/GrpcDurableTaskWorker.Processor.cs) | What the .NET worker expects from the server |
| [GrpcDurableTaskClient.cs](../src/Client/Grpc/GrpcDurableTaskClient.cs) | How the .NET client maps gRPC status codes to exceptions |
| [Dapr workflow protocol: Execution API](https://docs.dapr.io/contributing/protocol-reference/workflow-protocol/workflow-protocol-execution-api/) | An independent implementation's description of the same service |
| [Task hubs (Microsoft Learn)](https://learn.microsoft.com/azure/durable-task/common/durable-task-hubs) | Task hubs, work items, episodes, and how existing storage providers lay out data |

---

## Contents

- [Part I: Protocol reference](#part-i-protocol-reference)
  - [1. The big picture](#1-the-big-picture)
  - [2. Core concepts](#2-core-concepts)
  - [3. Wire conventions](#3-wire-conventions)
  - [4. The worker connection: `Hello` and `GetWorkItems`](#4-the-worker-connection-hello-and-getworkitems)
  - [5. Orchestration work items](#5-orchestration-work-items)
  - [6. Activity work items](#6-activity-work-items)
  - [7. Entity work items](#7-entity-work-items)
  - [8. Abandoning work items](#8-abandoning-work-items)
  - [9. Client (management) RPCs](#9-client-management-rpcs)
  - [10. History event catalog](#10-history-event-catalog)
  - [11. Runtime status state machine](#11-runtime-status-state-machine)
  - [12. End-to-end walkthroughs](#12-end-to-end-walkthroughs)
  - [13. Backend obligations checklist](#13-backend-obligations-checklist)
  - [14. What the in-process test host does not do](#14-what-the-in-process-test-host-does-not-do)
- [Part II: Proposed architecture for a document-database backend](#part-ii-proposed-architecture-for-a-document-database-backend)
  - [15. Assumptions and design goals](#15-assumptions-and-design-goals)
  - [16. Component overview](#16-component-overview)
  - [17. Data model](#17-data-model)
  - [18. Write protocols](#18-write-protocols)
  - [19. Using the change stream](#19-using-the-change-stream)
  - [20. Leases and completion tokens](#20-leases-and-completion-tokens)
  - [21. Idempotency and deduplication](#21-idempotency-and-deduplication)
  - [22. Large payloads on the file system](#22-large-payloads-on-the-file-system)
  - [23. Queries, purge, and retention](#23-queries-purge-and-retention)
  - [24. Scaling out](#24-scaling-out)
  - [25. Failure scenarios](#25-failure-scenarios)
  - [26. Suggested delivery plan and testing](#26-suggested-delivery-plan-and-testing)

---

# Part I: Protocol reference

## 1. The big picture

A Durable Task application has three roles:

| Role | Runs | Talks to the backend via |
| --- | --- | --- |
| **Client** | Application code that starts, queries, signals, and manages orchestrations | Unary RPCs (`StartInstance`, `GetInstance`, `RaiseEvent`, ...) |
| **Worker** | User code: orchestrators, activities, and entities | One long-lived server stream (`GetWorkItems`) plus unary completion RPCs (`CompleteOrchestratorTask`, ...) |
| **Backend (sidecar)** | Durable state, message routing, timers, scheduling | Implements `TaskHubSidecarService` |

The name "sidecar" is historical. The backend can be a local process, a shared service, or a managed cloud service such as the Durable Task Scheduler. The protocol is the same in every case.

```mermaid
flowchart LR
    subgraph App["Application process(es)"]
        C["DurableTaskClient<br/>(gRPC client)"]
        W["DurableTaskWorker<br/>(gRPC client)"]
    end
    subgraph Backend["Backend implementing TaskHubSidecarService"]
        API["Management API"]
        DISP["Dispatchers<br/>(orchestration / activity / entity)"]
        STORE[("Durable store<br/>instances, history,<br/>messages, timers")]
    end
    C -- "StartInstance, GetInstance,<br/>RaiseEvent, Terminate, ..." --> API
    W -- "GetWorkItems (server stream)" --> DISP
    DISP -- "WorkItem stream:<br/>OrchestratorRequest / ActivityRequest /<br/>EntityRequest / HealthPing" --> W
    W -- "CompleteOrchestratorTask /<br/>CompleteActivityTask /<br/>CompleteEntityTask / Abandon*" --> DISP
    API <--> STORE
    DISP <--> STORE
```

The most important design fact: **the worker is stateless and does no storage.** It gets everything it needs in the work item (history plus new events), runs user code, and returns a list of *actions*. The backend:

- turns those actions into history events and outgoing messages,
- commits them atomically,
- and decides what runs next.

## 2. Core concepts

| Concept | Meaning |
| --- | --- |
| **Task hub** | One logical namespace of instances, history, and pending work. One backend may host several. `CreateTaskHub`/`DeleteTaskHub` manage it. Apps that share a task hub compete for its work, so each app should have its own ([Microsoft Learn](https://learn.microsoft.com/azure/durable-task/common/durable-task-hubs)). |
| **Instance** | One orchestration (or entity) identified by `instanceId`, a string chosen by the client or generated by the backend. |
| **Execution** | One generation of an instance, identified by `executionId`. `ContinueAsNew`, restart, and rewind start a new execution under the same `instanceId`. |
| **History** | The append-only list of `HistoryEvent`s for the current execution. The worker *replays* it to rebuild orchestrator state deterministically. |
| **Message** | An event addressed to an instance that it has not processed yet: `ExecutionStarted`, `TaskCompleted`, `TimerFired`, `EventRaised`, and so on. Messages become history once an episode processes them. |
| **Episode** | One run of an orchestrator over its history plus a batch of new messages. It ends when the orchestrator awaits something it doesn't have yet. One episode is one orchestration work item. |
| **Work item** | A unit of work pushed to a worker: an orchestration episode, one activity invocation, or a batch of entity operations. |
| **Completion token** | An opaque string the backend attaches to each work item. The worker echoes it when it completes or abandons the item. It identifies *this specific delivery*. |
| **Action** | What an orchestrator wants done (`ScheduleTask`, `CreateTimer`, `CompleteOrchestration`, ...), returned in `OrchestratorResponse.actions`. |

Messages, history, and episodes relate like this:

```mermaid
flowchart LR
    M["Inbox messages<br/>(new events)"] -->|"dequeued into"| E["Episode N<br/>(work item)"]
    H["Committed history<br/>(past events)"] -->|"replayed by"| E
    E -->|"returns"| A["Actions"]
    A -->|"backend converts to"| NH["New history events<br/>(appended atomically)"]
    A -->|"backend converts to"| OM["Outgoing messages<br/>(activities, timers, other instances)"]
    NH --> H
```

## 3. Wire conventions

### 3.1 Nullable strings

All payloads (inputs, outputs, custom status, event data) are `google.protobuf.StringValue`, not `string`. **"Not set" (null) and "empty string" are different values.** A null input and an input of `""` must survive a round trip as different values. Store nullable fields in a way that keeps that difference.

Payloads are opaque text, normally JSON produced by the SDK's data converter. **The backend never parses them.** With large-payload externalization enabled, a payload may instead be a token such as `blob:v2:https://...` (see [§22](#22-large-payloads-on-the-file-system)). That is opaque to the backend too.

### 3.2 Timestamps

`google.protobuf.Timestamp` values are UTC. Set `HistoryEvent.timestamp` when the backend creates the event. Workers use history timestamps as the orchestrator's deterministic "current time" (`context.CurrentUtcDateTime` comes from `OrchestratorStarted.timestamp`), so **never rewrite a timestamp once the event is committed.**

### 3.3 Identifiers

- **Instance IDs.** The test host compares them case-insensitively (`StringComparer.OrdinalIgnoreCase`). Pick one rule and apply it everywhere: storage keys, message routing, queries. Case-sensitive (ordinal) comparison is the simpler and safer choice for a new backend.
- **Entity instance IDs** have the form `@{name}@{key}`, for example `@counter@user-42`. Entity names are lower-cased by the SDK and can't contain `@` ([EntityInstanceId.cs](../src/Abstractions/Entities/EntityInstanceId.cs)).
- **Execution IDs** are generated by the backend. The test host uses `Guid.NewGuid().ToString("N")`.
- **Event IDs** (`HistoryEvent.eventId`). For events created from an action, the event ID is the action's `id` (the orchestrator's sequence number). Activity, timer, and sub-orchestration responses point back to that ID through `taskScheduledId` / `timerId`. Events that don't come from an action use `-1`.
- **Completion tokens** are opaque, case-sensitive strings created by the backend. See [§20](#20-leases-and-completion-tokens).

### 3.4 Status codes

The .NET client maps gRPC status codes to exceptions, so getting them right is part of the contract:

| Situation | Status code | Client-side result |
| --- | --- | --- |
| `StartInstance` on an ID whose current status the reuse policy doesn't allow replacing | `ALREADY_EXISTS` | `OrchestrationAlreadyExistsException` |
| Invalid request arguments | `INVALID_ARGUMENT` | `ArgumentException` (on `StartInstance`) |
| Instance not found (`RestartInstance`, `RewindInstance`, `StreamInstanceHistory`) | `NOT_FOUND` | `ArgumentException` |
| Operation not valid in the current state (rewinding a non-failed instance, purging a running instance, restarting a non-terminal one) | `FAILED_PRECONDITION` | `InvalidOperationException` |
| Feature not implemented by this backend | `UNIMPLEMENTED` | `NotImplementedException` (rewind, purge, large-payload purge) |
| Client cancelled or deadline elapsed | `CANCELLED` / `DEADLINE_EXCEEDED` | `OperationCanceledException` |
| Unknown completion token | `NOT_FOUND` | Worker logs it and gives up on that completion |
| Transient backend failure | `UNAVAILABLE`, `INTERNAL`, `UNKNOWN`, `DEADLINE_EXCEEDED` | **Worker retries the completion call** with backoff ([Processor.ExecuteWithRetryAsync](../src/Worker/Grpc/GrpcDurableTaskWorker.Processor.cs)) |

Because the worker retries completion calls on transient errors, **every completion RPC must be idempotent with respect to its completion token** (see [§21](#21-idempotency-and-deduplication)).

## 4. The worker connection: `Hello` and `GetWorkItems`

### 4.1 `Hello(Empty) → Empty`

A liveness handshake. The .NET worker calls it with a deadline before each `GetWorkItems` attempt. A `DEADLINE_EXCEEDED` here is treated as a poisoned channel, and after repeated failures the worker recreates the channel. Return immediately. Optionally check authentication and that the task hub exists.

### 4.2 `GetWorkItems(GetWorkItemsRequest) → stream WorkItem`

This is the worker's single long-lived connection. The backend **pushes** work items down the stream. Completions come back as separate unary calls, not on this stream.

**Request fields**

| Field | Meaning for the backend |
| --- | --- |
| `maxConcurrentOrchestrationWorkItems` | Maximum orchestration work items outstanding (sent but not yet completed or abandoned) on this connection. **Respect it.** It is the worker's backpressure signal. |
| `maxConcurrentActivityWorkItems` | Same, for activities. |
| `maxConcurrentEntityWorkItems` | Same, for entity batches. |
| `capabilities` | Feature flags announced by the worker (below). |
| `workItemFilters` | Optional. Send only orchestrations, activities, and entities whose name (and version, if listed) match. An empty or absent filter means "everything". |

**Capabilities**

| Capability | If present, the backend may... |
| --- | --- |
| `WORKER_CAPABILITY_HISTORY_STREAMING` | Leave `pastEvents` empty, set `requiresHistoryStreaming = true` on an `OrchestratorRequest`, and let the worker fetch history through `StreamInstanceHistory`. The .NET worker always announces this capability ([GrpcDurableTaskWorkerOptions.cs](../src/Worker/Grpc/GrpcDurableTaskWorkerOptions.cs)). |
| `WORKER_CAPABILITY_SCHEDULED_TASKS` | Send schedule-triggered orchestration work items. |
| `WORKER_CAPABILITY_LARGE_PAYLOADS` | Send payload *reference tokens* instead of inline data. The worker resolves them through its configured `PayloadStore`. Without this capability, every payload must be inline. |

**Response stream**

`WorkItem` is a `oneof`:

| Case | When |
| --- | --- |
| `orchestratorRequest` | One orchestration episode ([§5](#5-orchestration-work-items)) |
| `activityRequest` | One activity invocation ([§6](#6-activity-work-items)) |
| `entityRequestV2` | A batch of entity operations, the newer model ([§7](#7-entity-work-items)) |
| `entityRequest` | A batch of entity operations, the older model ([§7](#7-entity-work-items)) |
| `healthPing` | Heartbeat. Carries no work. |

Each work item except `healthPing` carries `completionToken` (field 10).

**Stream lifecycle rules**

- **Send `healthPing` periodically** (for example every 30 seconds) when there is no other traffic. The .NET worker treats a stream that is silent for longer than its `SilentDisconnectTimeout` as dead and reconnects.
- **Multiple workers can connect at once,** and each opens its own stream. A production backend must spread work across all connected streams. The test host allows only one stream and rejects others with `RESOURCE_EXHAUSTED`. Don't copy that.
- **Writes to one gRPC stream must be serialized.** The test host uses a `SemaphoreSlim` for this.
- **When a stream ends** (the client cancels, or the transport breaks), the work items outstanding on it are in limbo: the worker may still complete them on another connection. Don't immediately hand them to another worker. Let the lease expire (see [§20](#20-leases-and-completion-tokens)), or keep accepting completions for tokens that are still valid.
- **For a graceful shutdown or drain,** end the stream with status `OK`. The worker reconnects with backoff.
- **Delivery is at least once.** The same logical work may be delivered more than once, under different completion tokens, after lease expiry or abandonment.

## 5. Orchestration work items

### 5.1 `OrchestratorRequest` (backend → worker)

| Field | Meaning |
| --- | --- |
| `instanceId`, `executionId` | The instance and execution this episode belongs to. |
| `pastEvents` | Committed history of the current execution, oldest first. Empty if the backend uses history streaming. |
| `newEvents` | Events for this episode, in this order: `OrchestratorStarted` first (timestamp = this episode's "now"), then the dequeued messages. On the first episode, `ExecutionStarted` comes right after `OrchestratorStarted`. |
| `requiresHistoryStreaming` | `true` means "`pastEvents` is not included. Call `StreamInstanceHistory` with `forWorkItemProcessing = true`." |
| `entityParameters.entityMessageReorderWindow` | Used with entities. Optional. |
| `orchestrationTraceContext` | Span ID and start time of the orchestration's tracing span, returned from earlier episodes. Echo the latest value back. |
| `properties` | Free-form metadata. Optional. |

**Building `newEvents`** ([TaskOrchestrationDispatcher.ExecuteWorkItemAsync](../src/InProcessTestHost/Sidecar/Dispatcher/TaskOrchestrationDispatcher.cs)):

1. Add a fresh `OrchestratorStarted` event (event ID `-1`, timestamp = now).
2. Append the dequeued inbox messages. Within a batch, put `ExecutionStarted` first, then messages that carry an execution ID, then the rest (`FilterAndSortMessages`).
3. Drop messages that belong to an older execution (stale activity results after `ContinueAsNew`). Drop messages for a completed instance, except a new `ExecutionStarted` (restart).
4. Don't create an episode for a message whose delivery time is in the future. That covers timers and scheduled starts.

**History streaming** ([TaskHubGrpcServer.ExecuteOrchestrator](../src/InProcessTestHost/Sidecar/Grpc/TaskHubGrpcServer.cs)): the test host streams once the serialized `pastEvents` exceed 1 MiB. With `forWorkItemProcessing = true`, the stream must return **exactly the snapshot the episode was dispatched with**, not a newer committed state. Key that snapshot by instance ID plus completion token, or by execution plus history length.

### 5.2 `OrchestratorResponse` (worker → backend, via `CompleteOrchestratorTask`)

| Field | Meaning |
| --- | --- |
| `instanceId`, `completionToken` | Must match the work item that was delivered. Reject a mismatch with `INVALID_ARGUMENT` and an unknown token with `NOT_FOUND`. |
| `actions` | Ordered list of `OrchestratorAction`s ([§5.3](#53-actions-and-their-effects)). |
| `customStatus` | New custom status. Null means "none". Store it on the instance. |
| `numEventsProcessed` | If set, the worker processed only the first *N* of `newEvents`. Keep the rest in the inbox for the next episode. If unset, treat every new event as processed. |
| `orchestrationTraceContext` | Persist it and send it back on later episodes. |
| `requiresHistory` | The worker needed history but didn't get it. Re-dispatch the episode with history included. |
| `isPartial`, `chunkIndex` | **Deprecated chunking.** The test host rejects them with `INVALID_ARGUMENT` and fails the orchestration. A new backend should do the same, or reassemble chunks before committing if it must support older SDKs. Note that the current .NET worker still chunks responses larger than `CompleteOrchestrationWorkItemChunkSizeInBytes` unless large-payload externalization is on. |

### 5.3 Actions and their effects

For each action, in order, the backend appends events to the history (**H**) and/or produces outgoing messages (**M**). This is the core of the backend.

| Action | Appended to history | Messages produced |
| --- | --- | --- |
| `scheduleTask` | `TaskScheduled` (eventId = action.id; name, version, input, tags, trace context) | Activity task → activity queue. Its result comes back as `TaskCompleted` / `TaskFailed` with `taskScheduledId` = action.id. |
| `createTimer` | `TimerCreated` (eventId = action.id, `fireAt`) | Delayed message `TimerFired { timerId = action.id, fireAt }` to **this instance**, delivered no earlier than `fireAt`. |
| `createSubOrchestration` | `SubOrchestrationInstanceCreated` (eventId = action.id, child instanceId, name, version, input) | `ExecutionStarted` → child instance, with `parentInstance = { taskScheduledId = action.id, name, version, orchestrationInstance = parent }` and a fresh execution ID. When the child finishes, it sends `SubOrchestrationInstanceCompleted` / `Failed` to the parent with that `taskScheduledId`. |
| `sendEvent` | `EventSent` (eventId = action.id, target instanceId, name, input) | `EventRaised { name, input }` → target instance. |
| `sendEntityMessage` | The matching entity event, as written in history | Entity message → target entity (see [§7](#7-entity-work-items)). |
| `terminateOrchestration` | (nothing; optionally record it) | `ExecutionTerminated { input = reason, recurse }` → target instance. |
| `completeOrchestration` (status `COMPLETED` / `FAILED` / `TERMINATED`) | `ExecutionCompleted { orchestrationStatus, result, failureDetails }` | If the instance has a parent: `SubOrchestrationInstanceCompleted { result }` (on `COMPLETED`) or `SubOrchestrationInstanceFailed { failureDetails }` (otherwise) → parent, with `taskScheduledId = parentInstance.taskScheduledId`. Wake anyone waiting on completion. |
| `completeOrchestration` (status `CONTINUED_AS_NEW`) | **Start a new execution:** throw away the old history, generate a new execution ID, and write `OrchestratorStarted`, then `ExecutionStarted { input = result, name, version = newVersion ?? old version, tags, parentInstance kept }`, then each `carryoverEvents` entry (typically unprocessed `EventRaised`s). | Throw away all messages produced *earlier in the same response* (activities, timers, sends to other instances). Then **immediately run another episode** on the new execution. The test host loops in-process. A backend can also commit and requeue. |
| `rewindOrchestration` | **Replace** the whole history with `newHistory` (see [§12.6](#126-rewind)) | Re-dispatch the instance so it resumes. |

Then:

- Append `OrchestratorCompleted` (event ID `-1`) at the end of the episode's events.
- Update the instance record: runtime status, custom status, `lastUpdatedTimestamp`, plus output, failure details, and `completedTimestamp` if terminal.
- **Commit all of it atomically:** history append, instance record, consumption of the inbox messages, and creation of the outgoing messages. If the commit fails, none of it may become visible. [§18.4](#184-completing-an-orchestration-episode) shows how to get this guarantee without multi-document transactions.

Validate as you go. Reject (fail the orchestration, or return `INVALID_ARGUMENT`) a `scheduleTask` with an empty name, a `sendEvent` without a target, or a `createSubOrchestration` without an instance ID.

**A response may contain no actions.** That is the normal case when an orchestrator is still waiting. Commit the consumed events and the custom status anyway.

### 5.4 Terminal statuses through actions

The backend never runs user code, so even termination goes through the worker:

- **Terminate:** the backend delivers `ExecutionTerminated` as a new event. The worker answers with `completeOrchestration(status = TERMINATED)`. A backend may also short-circuit (mark the instance terminated directly, without running an episode), which helps when no worker is available for that orchestrator. `SkipGracefulOrchestrationTerminations` exists for exactly this case.
- **Failure:** when user code throws, or the orchestrator isn't registered (`OrchestratorTaskNotFound`), or there's a version mismatch with `VersionFailureStrategy.Fail`, the worker returns `completeOrchestration(status = FAILED, failureDetails)`.

## 6. Activity work items

### 6.1 `ActivityRequest` (backend → worker)

| Field | Source |
| --- | --- |
| `name`, `version`, `input`, `tags`, `parentTraceContext` | From the `TaskScheduled` event |
| `taskId` | `TaskScheduled.eventId` (the orchestrator's action ID) |
| `orchestrationInstance` | `{ instanceId, executionId }` of the scheduling orchestration |

### 6.2 `ActivityResponse` (worker → backend, via `CompleteActivityTask`)

| Field | Meaning |
| --- | --- |
| `instanceId`, `taskId`, `completionToken` | Must match the delivery. The test host checks all three. |
| `result` | Set on success |
| `failureDetails` | Set on failure. If present, the outcome is a failure even when `result` is set. |

Effect: delete the activity task, and send one message to the orchestration (`instanceId` **and** `executionId` from the request):

- `TaskCompleted { taskScheduledId = taskId, result }`, or
- `TaskFailed { taskScheduledId = taskId, failureDetails }`.

Retry policies are applied **inside the orchestrator** (the SDK schedules a retry timer and a new `TaskScheduled`). The backend doesn't retry failed activities itself. It only re-delivers activities that were **abandoned or whose lease expired**.

## 7. Entity work items

Entities are durable actors: each has a name, a key, a serialized state, and processes operations one at a time. There are two wire models, and **the worker must be configured to match the backend**.

| | V1 (`entityRequest` / `EntityBatchRequest`) | V2 (`entityRequestV2` / `EntityRequest`) |
| --- | --- | --- |
| Used by | DT Core-style backends | The Durable Task Scheduler. Recommended for a new backend. |
| Operations delivered as | `OperationRequest` list | `HistoryEvent` list (`entityOperationSignaled` / `entityOperationCalled`) |
| How orchestrations talk to entities | `sendEvent` actions to `@name@key` instances, with JSON-encoded event names and data (legacy DT Core encoding) | Explicit `sendEntityMessage` actions and entity history events |
| Who manages locks and critical sections | Entity code inside the SDK | **The backend** |
| Worker setting (.NET) | default | `GrpcDurableTaskWorkerOptions.ConfigureForAzureManaged()` sets `ConvertOrchestrationEntityEvents` and `InsertEntityUnlocksOnCompletion` ([InternalOptionsExtensions.cs](../src/Worker/Grpc/Internal/InternalOptionsExtensions.cs)) |

### 7.1 V2 entity flow (recommended)

**From an orchestration** (`sendEntityMessage` action):

| Message | Meaning | Backend responsibility |
| --- | --- | --- |
| `entityOperationSignaled` | One-way operation | Put it in the entity's queue. Honor `scheduledTime`. |
| `entityOperationCalled` | Request/response operation, with `parentInstanceId` / `parentExecutionId` | Put it in the queue. After it runs, send `EntityOperationCompleted { requestId, output }` or `EntityOperationFailed { requestId, failureDetails }` to the parent orchestration. |
| `entityLockRequested` | Enter a critical section on `lockSet` (sorted entity IDs) | Acquire the locks in `lockSet` order. While an entity is locked, it accepts operations only from the lock holder (`lockedBy`). When all are held, send `EntityLockGranted { criticalSectionId }` to the orchestration. |
| `entityUnlockSent` | Leave the critical section | Release the lock on `targetInstanceId`. If the orchestration finishes while holding locks, the .NET worker appends unlocks automatically (`InsertEntityUnlocksOnCompletion`). |

**From a client:** `SignalEntity { instanceId, name (operation), input, requestId, scheduledTime }` enqueues a signal.

**Dispatch:** when an entity has queued operations and is not running, send

```text
WorkItem.entityRequestV2 = EntityRequest {
  instanceId, executionId,
  entityState,            // null if the entity doesn't exist yet
  operationRequests[]     // HistoryEvents: entityOperationSignaled / entityOperationCalled
}
```

**Completion** (`CompleteEntityTask(EntityBatchResult)`):

| Field | Meaning |
| --- | --- |
| `results[i]` | Outcome of operation *i* (success or failure). It may cover **fewer** operations than were sent. Keep the remainder queued. |
| `operationInfos[i]` | `requestId` and `responseDestination` (null for signals). Tells you where to send each result. |
| `actions` | `sendSignal` (signal another entity, optionally scheduled) and `startNewOrchestration` (fire-and-forget orchestration start) |
| `entityState` | The new serialized state. **Null means the entity was deleted.** |
| `failureDetails` | A framework-level failure. **Commit nothing.** Abandon the batch and retry it later. |
| `requiresState` | The worker needed state that wasn't sent. Re-dispatch with state. |

Commit atomically: the new state, removal of the processed operations from the queue, the response messages, and the action messages.

## 8. Abandoning work items

`AbandonTaskOrchestratorWorkItem`, `AbandonTaskActivityWorkItem`, and `AbandonTaskEntityWorkItem` each take a `completionToken`. The worker calls them when:

- it hit an unexpected local error,
- an orchestration filter rejected the instance,
- or there was a version mismatch with `VersionFailureStrategy.Reject`.

Effect: release the lease and make the work available again, ideally after a short delay so the same worker doesn't immediately get it back. **Nothing from the abandoned execution may be committed.** The inbox messages stay in the inbox.

## 9. Client (management) RPCs

| RPC | Semantics a backend should implement |
| --- | --- |
| `StartInstance(CreateInstanceRequest)` | Create the instance with status `PENDING`, and enqueue `ExecutionStarted { name, version, input, tags, parentTraceContext, scheduledStartTimestamp, orchestrationInstance = { instanceId, new executionId } }`. If `instanceId` is empty, generate one. **Reuse policy:** `orchestrationIdReusePolicy.replaceableStatus` lists the *current* statuses that may be overwritten. If the instance exists in any other status → `ALREADY_EXISTS`. With no policy, the test host does no check and always overwrites ([ProtoUtils.ConvertReusePolicyToDedupeStatuses](../src/Client/Grpc/ProtoUtils.cs) returns `null`). A safer default for a real backend is to reject when the instance is `PENDING`, `RUNNING`, or `SUSPENDED`, and replace when it is terminal. Replacing discards the old history. `scheduledStartTimestamp` delays the first episode. Returns `instanceId`. |
| `GetInstance(GetInstanceRequest)` | `exists = false` if unknown. Otherwise return `OrchestrationState`. Include `input`, `output`, `customStatus`, and `failureDetails` **only if** `getInputsAndOutputs` is set. Fill every metadata field: `name`, `version`, status, created / lastUpdated / completed / scheduledStart timestamps, `executionId`, `parentInstanceId`, `tags`. The test host leaves several of these empty. |
| `WaitForInstanceStart(GetInstanceRequest)` | Block until the instance exists and its status is not `PENDING`, or the call is cancelled or hits its deadline. Then return the same payload as `GetInstance`. Prefer change notifications over polling (the test host polls every 500 ms). |
| `WaitForInstanceCompletion(GetInstanceRequest)` | Block until the status is terminal (`COMPLETED`, `FAILED`, `TERMINATED`, `CANCELED`). The client may also apply its own deadline. |
| `RaiseEvent(RaiseEventRequest)` | Enqueue `EventRaised { name, input }` to the instance. For an unknown instance the .NET client has no special mapping. Either return `NOT_FOUND` or buffer the event until the instance starts. Document which you chose. |
| `TerminateInstance(TerminateRequest)` | Enqueue `ExecutionTerminated { input = output, recurse = recursive }`. With `recursive`, also terminate running sub-orchestrations. Ignore terminal instances. |
| `SuspendInstance` / `ResumeInstance` | Enqueue `ExecutionSuspended` / `ExecutionResumed { input = reason }`. The worker buffers other events while suspended. The backend sets the status to `SUSPENDED` / `RUNNING` when the episode that contains the event commits. |
| `RewindInstance(RewindInstanceRequest)` | Only for `FAILED` instances (`FAILED_PRECONDITION` otherwise, `NOT_FOUND` if unknown). See [§12.6](#126-rewind). Return `UNIMPLEMENTED` if not supported. |
| `RestartInstance(RestartInstanceRequest)` | Only for terminal instances (`FAILED_PRECONDITION` otherwise, `NOT_FOUND` if unknown). Start a new execution with the original name, version, and input, under the same ID or a new one (`restartWithNewInstanceId`). Returns the instance ID used. |
| `QueryInstances(QueryInstancesRequest)` | Filter by `runtimeStatus[]`, `createdTimeFrom/To`, `instanceIdPrefix`. Page by `maxInstanceCount` and an opaque `continuationToken`. Include payloads only if `fetchInputsAndOutputs`. Return a non-null `continuationToken` only if more results may exist. |
| `ListInstanceIds(ListInstanceIdsRequest)` | Lightweight paging over instance IDs filtered by `runtimeStatus[]` and **completed**-time range. `lastInstanceKey` is the paging cursor. |
| `PurgeInstances(PurgeInstancesRequest)` | `oneof`: a single `instanceId`, a `purgeInstanceFilter` (created range, statuses, optional `timeout`), or an `instanceBatch` (up to 500 IDs). Delete **terminal** instances only: their history, inbox, and stored payloads. `recursive` also purges sub-orchestrations. Return `deletedInstanceCount`. When the purge stopped because of the timeout, set `isComplete = false`, and the client calls again. |
| `StreamInstanceHistory(StreamInstanceHistoryRequest)` | Stream `HistoryChunk`s of the requested execution (latest if `executionId` is empty). `NOT_FOUND` if unknown. See [§5.1](#51-orchestratorrequest-backend--worker) for `forWorkItemProcessing`. Keep chunks well under the gRPC message limit; the test host uses 256 KiB. |
| `CreateTaskHub(recreateIfExists)` / `DeleteTaskHub` | Provision or tear down the task hub's storage. |
| `SkipGracefulOrchestrationTerminations` | Mark up to 500 instances `TERMINATED` directly in storage, without running an episode. Return the IDs it could not terminate: already terminal, holding entity locks, not orchestrations, or missing. |
| `SignalEntity` | See [§7.1](#71-v2-entity-flow-recommended). |
| `GetEntity(instanceId, includeState)` | `EntityMetadata { instanceId, lastModifiedTime, backlogQueueSize, lockedBy, serializedState? }` |
| `QueryEntities(EntityQuery)` | Filter by ID prefix and last-modified range. Paged. `includeTransient` also returns entities with no state that still have queued work or locks. |
| `CleanEntityStorage` | Remove empty entities (`removeEmptyEntities`) and release locks held by orchestrations that are no longer running (`releaseOrphanedLocks`). Paged. |

The optional **`LargePayloadPurge`** service ([large_payload_purge.proto](../src/Grpc/durable-task-scheduler/large_payload_purge.proto)) lets a backend hand blob deletion to workers when payloads are externalized by the SDK into storage only the worker can reach. When the backend owns the payload store itself, as in [§22](#22-large-payloads-on-the-file-system), you don't need it. Return `UNIMPLEMENTED`.

## 10. History event catalog

"Origin" says what creates each event. **A** means the backend creates it from an action, **M** means it arrives as a message and enters history when an episode processes it, and **B** means the backend creates it on its own.

| Event | Origin | Key fields | Notes |
| --- | --- | --- | --- |
| `orchestratorStarted` | B | timestamp | First event of every episode. Its timestamp is the orchestrator's "now". |
| `orchestratorCompleted` | B | — | Last event of every committed episode |
| `executionStarted` | M | name, version, input, orchestrationInstance, parentInstance, scheduledStartTimestamp, parentTraceContext, orchestrationSpanID, tags | First real event of an execution |
| `executionCompleted` | A | orchestrationStatus, result, failureDetails | Terminal |
| `executionTerminated` | M | input (reason), recurse | |
| `executionSuspended` / `executionResumed` | M | input (reason) | |
| `executionRewound` | M | reason, plus parent fields when rewinding a sub-orchestration | See [§12.6](#126-rewind) |
| `taskScheduled` | A | name, version, input, tags, parentTraceContext | eventId = action id |
| `taskCompleted` / `taskFailed` | M | taskScheduledId, result / failureDetails | |
| `timerCreated` | A | fireAt | eventId = action id |
| `timerFired` | M | fireAt, timerId | Delivered no earlier than `fireAt` |
| `subOrchestrationInstanceCreated` | A | instanceId, name, version, input, tags | eventId = action id |
| `subOrchestrationInstanceCompleted` / `Failed` | M | taskScheduledId, result / failureDetails | |
| `eventSent` | A | instanceId, name, input | |
| `eventRaised` | M | name, input | |
| `continueAsNew` | — | input | Legacy. Not produced by current SDKs. |
| `genericEvent`, `historyState` | — | | Rare or legacy |
| `entityOperationSignaled` / `Called` | A (orchestration side) / M (entity side) | requestId, operation, input, scheduledTime, parent / target IDs | Some fields are filled only in messages, others only in histories. See the proto comments. |
| `entityLockRequested` / `entityUnlockSent` | A | criticalSectionId, lockSet, position, parent / target IDs | |
| `entityLockGranted` | M | criticalSectionId | |
| `entityOperationCompleted` / `Failed` | M | requestId, output / failureDetails | |

## 11. Runtime status state machine

```mermaid
stateDiagram-v2
    [*] --> PENDING: StartInstance
    PENDING --> RUNNING: first episode commits
    RUNNING --> SUSPENDED: episode with ExecutionSuspended commits
    SUSPENDED --> RUNNING: episode with ExecutionResumed commits
    RUNNING --> COMPLETED: completeOrchestration(COMPLETED)
    RUNNING --> FAILED: completeOrchestration(FAILED)
    RUNNING --> TERMINATED: completeOrchestration(TERMINATED)
    SUSPENDED --> TERMINATED: terminate
    RUNNING --> RUNNING: completeOrchestration(CONTINUED_AS_NEW)<br/>(new executionId)
    FAILED --> RUNNING: RewindInstance
    COMPLETED --> PENDING: StartInstance (reuse policy) / RestartInstance
    FAILED --> PENDING: StartInstance (reuse policy) / RestartInstance
    TERMINATED --> PENDING: StartInstance (reuse policy) / RestartInstance
```

`CONTINUED_AS_NEW` appears as a status only briefly inside an episode, before the next execution starts. `CANCELED` is defined but unused by current SDKs.

## 12. End-to-end walkthroughs

### 12.1 Orchestration that calls one activity

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant B as Backend
    participant W as Worker
    W->>B: Hello
    W->>B: GetWorkItems(capabilities, limits)
    C->>B: StartInstance(name="Greet", input)
    Note over B: instance PENDING<br/>inbox: [ExecutionStarted]
    B-->>W: WorkItem.orchestratorRequest<br/>past=[]<br/>new=[OrchestratorStarted, ExecutionStarted]<br/>token=T1
    W->>B: CompleteOrchestratorTask(T1, actions=[scheduleTask#0 "SayHello"])
    Note over B: atomically: history += [OS, ES, TaskScheduled#0, OC]<br/>status RUNNING; inbox cleared<br/>activity task created
    B-->>W: WorkItem.activityRequest(name="SayHello", taskId=0, token=T2)
    W->>B: CompleteActivityTask(T2, result)
    Note over B: atomically: delete activity task<br/>inbox += TaskCompleted(taskScheduledId=0)
    B-->>W: WorkItem.orchestratorRequest<br/>past=[OS, ES, TS#0, OC]<br/>new=[OrchestratorStarted, TaskCompleted#0]<br/>token=T3
    W->>B: CompleteOrchestratorTask(T3, actions=[completeOrchestration(COMPLETED, result)])
    Note over B: history += [OS, TC#0, ExecutionCompleted, OC]<br/>status COMPLETED; notify waiters
    C->>B: WaitForInstanceCompletion
    B-->>C: OrchestrationState(COMPLETED, output)
```

If both results of a fan-out are already in the inbox, one episode can process them together. How messages are batched into episodes is up to the backend.

### 12.2 Durable timer

1. The worker returns `createTimer#3 { fireAt = T }`.
2. The backend appends `TimerCreated#3` to history and stores a delayed message `TimerFired { timerId = 3, fireAt = T }` that becomes visible at `T`.
3. At or after `T`, the message triggers an episode with `newEvents = [OrchestratorStarted, TimerFired#3]`.

Timers must survive backend restarts, so persist them. Never keep them only in memory (the test host uses `Task.Delay`).

### 12.3 Sub-orchestration

1. The parent returns `createSubOrchestration#5 { instanceId = "child", name, input }`.
2. The backend appends `SubOrchestrationInstanceCreated#5` to the parent's history and enqueues `ExecutionStarted { parentInstance = { taskScheduledId = 5, orchestrationInstance = parent } }` to `child`.
3. When the child completes, its completion action produces `SubOrchestrationInstanceCompleted { taskScheduledId = 5, result }` for the parent.
4. If `child` already exists and is running, fail the parent's task with `SubOrchestrationInstanceFailed`. Don't hijack the existing instance.

### 12.4 External events

`RaiseEvent` (from a client) or `sendEvent` (from another orchestration) produces `EventRaised { name, input }` in the target's inbox. The orchestrator SDK matches it by name to a pending `WaitForExternalEvent`, or buffers it. If the orchestration calls `ContinueAsNew(preserveUnprocessedEvents: true)`, the buffered events come back as `carryoverEvents`. The test host also re-adds self-targeted `EventRaised` messages emitted during continue-as-new.

### 12.5 Continue-as-new

The response contains `completeOrchestration { status = CONTINUED_AS_NEW, result = newInput, newVersion?, carryoverEvents[] }`. The backend:

1. throws away all other outgoing messages from this response,
2. starts a new execution: a new `executionId`, history reset to `[OrchestratorStarted, ExecutionStarted(newInput), ...carryoverEvents]`,
3. and runs the next episode right away.

Messages that arrive later for the old `executionId`, such as late activity results, are dropped.

### 12.6 Rewind

Rewind is a two-step handshake ([RewindOrchestrationHandler.cs](../src/Worker/Grpc/RewindOrchestrationHandler.cs)):

1. `RewindInstance(id, reason)`. The instance must be `FAILED`. The backend enqueues `ExecutionRewound { reason }` and dispatches an episode whose `newEvents` are **exactly** `[OrchestratorStarted, ExecutionRewound]`. `pastEvents` still contains the failed history, including `ExecutionCompleted(FAILED)`.
2. The worker returns a single `rewindOrchestration { newHistory }` action. The new history has the failed tasks, failed sub-orchestrations, their `TaskScheduled` entries, and the `ExecutionCompleted` removed, and the `ExecutionStarted` has a **new execution ID**.
3. The backend **replaces** the history with `newHistory`, sets the status back to `RUNNING`, and:
   - re-runs the failed activities by dispatching another episode,
   - and sends rewinds to the failed sub-orchestrations (filling `parentExecutionId`, `instanceId`, and `parentTraceContext` in their `ExecutionRewound`).
4. A second `ExecutionRewound` delivered on a history that has no `ExecutionCompleted` just restarts normal execution.

This is the most intricate flow. Implement it last, and test it against the DTS emulator if you can ([test/Grpc.IntegrationTests/DtsRewindIntegrationTests.cs](../test/Grpc.IntegrationTests/DtsRewindIntegrationTests.cs)).

## 13. Backend obligations checklist

1. **One active episode per instance.** Never dispatch two orchestration work items for the same instance at the same time. The same goes for entities.
2. **Atomic episode commit.** History append, status, consumed inbox messages, and produced messages all become visible together, or not at all.
3. **Episodes replay deterministically.** `pastEvents` must be exactly what was committed, in order, with the original timestamps.
4. **At-least-once delivery, exactly-once effect.** Re-delivery is fine. Committing two results for the same delivery is not. Validate tokens and dedupe messages ([§21](#21-idempotency-and-deduplication)).
5. **Durable timers and scheduled starts.**
6. **Execution scoping.** Route responses with their `executionId`, and drop stale ones.
7. **Respect the worker's limits:** the concurrency limits, work-item filters, and capabilities in `GetWorkItemsRequest`.
8. **Keep the stream alive** with `healthPing`s, and tolerate reconnects.
9. **Keep nullable strings nullable.** Never parse payloads.
10. **Use the status codes from [§3.4](#34-status-codes)** so the SDK raises the right exceptions.
11. **Lease expiry.** If a worker vanishes mid-episode, the work must eventually be re-delivered.
12. **Parent notification.** Every terminal sub-orchestration reports back to its parent, unless it was purged or the parent was terminated.

## 14. What the in-process test host does not do

The test host is a good guide to *message flow*, but it was built for tests. Don't copy these simplifications:

| Area | Test host behavior | Production expectation |
| --- | --- | --- |
| Durability | Everything is in memory. Timers use `Task.Delay`. | Persist all state, messages, and timers. |
| Workers | Exactly one `GetWorkItems` stream | Many workers, with load spread across them |
| Leases | `LockedUntilUtc = DateTime.MaxValue`. No renewal, no expiry. | Leases that expire and can be renewed ([§20](#20-leases-and-completion-tokens)) |
| Abandon RPCs | Return immediately and do nothing. The pending work stays pending until the process restarts. | Release the lease and requeue. |
| Entities | Not implemented (`CompleteEntityTask`, `SignalEntity`, `GetEntity`, `QueryEntities`, `CleanEntityStorage`, `AbandonTaskEntityWorkItem` return `UNIMPLEMENTED`) | Implement V2 ([§7](#7-entity-work-items)). |
| Ignored actions | `terminateOrchestration`, `sendEntityMessage`, `rewindOrchestration` are logged and ignored | Implement them. |
| Missing RPCs | `RewindInstance`, `ListInstanceIds`, `SkipGracefulOrchestrationTerminations` → `UNIMPLEMENTED` | Implement them, or return `UNIMPLEMENTED` on purpose. |
| Recursive terminate and purge | `recursive` flags are ignored | Follow parent/child links. |
| Purge by `instanceBatch` | Not supported | Supported |
| `GetInstance` fields | `version`, `executionId`, `completedTimestamp`, `parentInstanceId`, `scheduledStartTimestamp` left empty | Fill them all. |
| Message dedupe | None (`TODO` in `FilterAndSortMessages`) | Required |
| Query paging | Index into a dictionary snapshot | A stable, ordered cursor |

---

# Part II: Proposed architecture for a document-database backend

## 15. Assumptions and design goals

**What the database provides**

| Capability | Assumption |
| --- | --- |
| Atomicity | A single document write (insert, replace, patch, delete) is atomic. **No multi-document transactions.** |
| Concurrency control | Every document has a version or ETag. A write can be conditional ("replace only if version = v"; "create only if absent"). |
| Change stream | An ordered stream (per partition at least) of insert, update, and delete events, with a resumable cursor. Delivery is at least once. |
| Queries | Secondary indexes on a few fields, for example `(kind, status, createdAt)`. |
| Document size | Bounded (often 1–16 MB). Large values must live outside the document. |
| Large values | Stored on a file system reachable from every backend node (for example a shared or network file system). Documents keep references. |

**Design goals**

1. Meet every obligation in [§13](#13-backend-obligations-checklist), especially the **atomic episode commit**, using only single-document atomicity.
2. React to change events instead of polling.
3. Scale out horizontally: several backend nodes, many workers.
4. Bounded document sizes, whatever the history length or payload size.

**The core idea.** Make the **instance document the unit of atomicity**. Everything an episode commit must change together goes into one conditional write of that document. That includes an **outbox** of produced messages. Everything else becomes either:

- **write-before-commit and immutable**: history chunks and payload files, made visible only when the instance document references them, or
- **derived after commit, and idempotent**: message fan-out, activity tasks, timers, and index updates, all driven from the change stream.

This is the *transactional outbox* pattern, applied per instance.

## 16. Component overview

```mermaid
flowchart TB
    subgraph Workers["SDK workers"]
        W1[Worker 1]
        W2[Worker 2]
    end
    subgraph Clients["SDK clients"]
        CL[Client]
    end

    subgraph BackendNode["Backend node (stateless, N replicas)"]
        GRPC["gRPC front end<br/>TaskHubSidecarService"]
        CONN["Connection manager<br/>(streams, limits, filters, health pings)"]
        OD["Orchestration dispatcher"]
        AD["Activity dispatcher"]
        ED["Entity dispatcher"]
        RELAY["Outbox relay"]
        TIMER["Timer / delayed-message promoter"]
        WAIT["Waiter hub<br/>(WaitForInstance*)"]
        GC["Sweeper / GC<br/>(orphans, purge, retention)"]
        PAY["Payload service<br/>(file-system refs)"]
    end

    DB[("Document database")]
    CF{{"Change stream"}}
    FS[("Shared file system<br/>large payloads")]

    W1 & W2 <-->|GetWorkItems / Complete*| GRPC
    CL -->|management RPCs| GRPC
    GRPC --> CONN
    CONN <--> OD & AD & ED
    OD & AD & ED & GRPC <--> DB
    PAY <--> FS
    OD & AD & ED & GRPC <--> PAY
    DB --> CF
    CF --> RELAY & OD & AD & ED & WAIT & TIMER
    RELAY --> DB
    TIMER --> DB
    GC --> DB & FS
```

| Component | Responsibility |
| --- | --- |
| gRPC front end | Implements the RPCs. Thin: validates and translates to store operations. |
| Connection manager | Tracks worker streams, their capabilities, filters, and free slots per kind. Serializes writes per stream. Sends `healthPing`s. |
| Dispatchers | Pick ready work (from change events, plus a periodic catch-up scan), take a lease, build the work item, and send it to a worker stream with a free slot. |
| Outbox relay | Consumes instance-document changes. Turns outbox entries into message, activity, and timer documents (idempotently), then trims the outbox. |
| Timer promoter | Turns delayed messages into ready ones when they come due. |
| Waiter hub | Resolves `WaitForInstanceStart` / `WaitForInstanceCompletion` calls from change events. |
| Sweeper / GC | Expires leases, collects orphaned chunks and files, runs purge and retention. |
| Payload service | Externalizes large values to the file system and resolves references. |

All components are stateless apart from change-stream cursors and leases, which also live in the database ([§24](#24-scaling-out)).

## 17. Data model

All documents carry `hub` (task hub name), `id`, `kind`, and the database's version or ETag (shown as `_v`). Partition by `instanceId` wherever the database supports partition keys, so an instance's documents live together.

### 17.1 Instance document (`kind: "instance"`). The unit of atomicity.

```jsonc
{
  "id": "inst|order-123",
  "kind": "instance",
  "hub": "orders",
  "instanceId": "order-123",
  "executionId": "6f1c...",
  "name": "ProcessOrder",
  "version": "1.0",
  "status": "RUNNING",                    // PENDING | RUNNING | SUSPENDED | COMPLETED | FAILED | TERMINATED
  "createdAt": "2026-10-26T10:00:00Z",
  "lastUpdatedAt": "2026-10-26T10:00:05Z",
  "completedAt": null,
  "scheduledStartAt": null,
  "parent": null,                         // { instanceId, executionId, name, version, taskScheduledId }
  "tags": { "tenant": "contoso" },
  "input":  { "inline": "{\"sku\":42}" }, // or { "ref": "fs:v1:..." } or null
  "output": null,
  "customStatus": null,
  "failureDetails": null,
  "traceContext": { "spanId": "...", "spanStartTime": "..." },

  // History: an ordered list of immutable chunk ids (see 17.2). Only listed chunks are real.
  "history": { "chunks": ["h|order-123|6f1c|0|a1b2", "h|order-123|6f1c|1|c3d4"], "eventCount": 9 },

  // Inbox bookkeeping (see 17.3 and 21)
  "inbox": {
    "consumedIds": ["m|...", "m|..."],    // bounded dedupe window
    "pendingCount": 0                     // hint for "has work"; may be stale
  },

  // Transactional outbox: written atomically with the episode commit, drained by the relay
  "outbox": [
    { "oid": "o|order-123|6f1c|e7|0", "type": "activity", "taskId": 0, "name": "Charge", "input": {"ref":"fs:v1:..."} },
    { "oid": "o|order-123|6f1c|e7|1", "type": "timer", "timerId": 1, "fireAt": "2026-10-26T11:00:00Z" }
  ],

  // Lease for the single active episode (see 20)
  "lease": { "owner": "node-3", "token": "ord|order-123|e7|9f8e", "episode": 7, "expiresAt": "2026-10-26T10:05:05Z" },
  "episode": 7,                           // monotonically increasing episode counter

  "_v": "0x8D..."
}
```

### 17.2 History chunk (`kind: "history"`): immutable, insert-only

```jsonc
{
  "id": "h|order-123|6f1c|1|c3d4",        // instance | execution | episode | random attempt id
  "kind": "history",
  "instanceId": "order-123",
  "executionId": "6f1c...",
  "episode": 1,
  "events": [ /* HistoryEvent as protobuf-JSON or protobuf-binary (base64); large payload fields become refs */ ]
}
```

A chunk becomes part of the history **only** once it is listed in `instance.history.chunks`. Chunks that aren't listed are orphans left by failed commits. The sweeper deletes them after a grace period.

Store events in protobuf form (binary, or the canonical protobuf JSON mapping). Then `pastEvents` can be served without converting through another object model.

### 17.3 Message document (`kind: "message"`): the inbox, insert-only

```jsonc
{
  "id": "m|order-123|from:order-123:6f1c:e7:1",  // deterministic, see 21
  "kind": "message",
  "instanceId": "order-123",              // target
  "targetExecutionId": "6f1c...",         // null = any or current
  "visibleAt": "2026-10-26T11:00:00Z",    // timers and scheduled starts; "now" for normal messages
  "seq": 1730000000123,                   // ordering hint (source commit time + index)
  "event": { "timerFired": { "timerId": 1, "fireAt": "..." }, "eventId": -1, "timestamp": "..." }
}
```

Messages are separate documents rather than an array in the target's instance document. That way, senders (other instances, the activity completion path, clients) **never contend** on the target's version: they only insert. The target "consumes" messages by recording their IDs in `inbox.consumedIds` during its own atomic commit. Message documents are deleted afterwards, which is safe because consumption has already been recorded ([§21](#21-idempotency-and-deduplication)).

### 17.4 Activity task document (`kind: "activity"`)

```jsonc
{
  "id": "a|order-123|6f1c|0",             // instance | execution | taskId (deterministic)
  "kind": "activity",
  "instanceId": "order-123", "executionId": "6f1c...", "taskId": 0,
  "name": "Charge", "version": null, "input": { "ref": "fs:v1:..." }, "tags": {}, "parentTraceContext": null,
  "lease": null,                          // { owner, token, expiresAt, attempt }
  "visibleAt": "2026-10-26T10:00:05Z"
}
```

### 17.5 Entity document (`kind: "entity"`)

```jsonc
{
  "id": "ent|@counter@user-42",
  "kind": "entity",
  "instanceId": "@counter@user-42",
  "state": { "inline": "5" },             // null = entity does not exist
  "lockedBy": null,                       // orchestration instance id holding the lock
  "lockQueue": [],                        // pending lock requests (criticalSectionId, position, lockSet, parent)
  "inbox": { "consumedIds": [] },
  "outbox": [],
  "lease": null, "lastModifiedAt": "...", "_v": "..."
}
```

Entity operations are message documents addressed to the entity, exactly like orchestration messages. The entity document follows the same commit-with-outbox pattern as instances.

### 17.6 Other documents

| Kind | Purpose |
| --- | --- |
| `hub` | Task hub metadata and settings (created by `CreateTaskHub`) |
| `cursor` | Saved change-stream position per consumer group or partition |
| `ownership` | Which backend node owns which partition ([§24](#24-scaling-out)) |
| `payload-tombstone` | File references to delete after a purge ([§23](#23-queries-purge-and-retention)) |

## 18. Write protocols

The notation `CAS(doc, v)` means "conditional replace, expecting version `v`". `CREATE` means "insert only if the ID doesn't exist".

### 18.1 `StartInstance`

1. Externalize the input if it's large ([§22](#22-large-payloads-on-the-file-system)).
2. Read `inst|{id}`.
   - **Missing:** `CREATE` the instance document with `status = PENDING`, a new `executionId`, and `outbox = [ExecutionStarted → self]`. If the create fails because the ID now exists, re-read and apply the reuse policy.
   - **Exists:** check `replaceableStatus` (or the default rule). If replacement is allowed, `CAS` the document to a fresh `PENDING` state with a new `executionId`, empty `history.chunks`, an empty outbox apart from `ExecutionStarted`, and no lease. The old history chunks become orphans for the GC. Otherwise return `ALREADY_EXISTS`.
3. The relay turns the `ExecutionStarted` outbox entry into a message document (with `visibleAt = scheduledStartTimestamp ?? now`).

> An alternative for step 2 is to write the `ExecutionStarted` message directly, then create the instance. Keeping it in the outbox means a crash can't leave a `PENDING` instance with no start message.

### 18.2 `RaiseEvent`, `TerminateInstance`, `SuspendInstance`, `ResumeInstance`, `SignalEntity`

`CREATE` one message document addressed to the target. The message ID includes a client-supplied idempotency key where one exists (`requestId` for entities), or a fresh ULID otherwise. No instance-document write is needed, so these never conflict with a running episode.

### 18.3 Dispatching an orchestration episode

An instance is **ready** when it has visible, unconsumed messages, is not leased (or its lease has expired), and is not terminal (except for an `ExecutionStarted` that restarts it).

1. A change event (a new message document, or an instance commit that left messages behind) tells the dispatcher that owns the partition that the instance may be ready ([§19](#19-using-the-change-stream)).
2. **Acquire the lease:** `CAS(instance, v)` setting `lease = { owner, token = new, episode = episode + 1, expiresAt = now + leaseDuration }`. If it fails, someone else has the instance or it just changed. Re-read and decide again.
3. Load the history: read the chunks in `history.chunks` (one batch read). Build `pastEvents`.
4. Load the inbox: query `message` documents for `instanceId` where `visibleAt <= now` and `id ∉ inbox.consumedIds`, ordered by `seq`. Apply the filtering rules from [§5.1](#51-orchestratorrequest-backend--worker) (stale execution, terminal instance). Cap the batch size.
5. Build `newEvents = [OrchestratorStarted(now), ...messages]`. Remember the message IDs in the lease context (in memory, keyed by token).
6. Resolve payload references to inline values, unless the worker announced `LARGE_PAYLOADS` and the reference is something the worker can resolve ([§22.4](#224-two-layers-of-externalization)).
7. Send `WorkItem { orchestratorRequest, completionToken = lease.token }` to a worker stream with a free orchestration slot that matches the filters. If the history is large and the worker supports it, set `requiresHistoryStreaming` and keep the snapshot (the chunk list) under the token.

If no worker stream fits (because of filters or full slots), don't take the lease at all. Leave the instance ready.

### 18.4 Completing an orchestration episode

This is where single-document atomicity matters most.

```mermaid
sequenceDiagram
    autonumber
    participant W as Worker
    participant N as Backend node
    participant FS as File system
    participant DB as Document DB
    participant R as Outbox relay (change stream)

    W->>N: CompleteOrchestratorTask(token, actions, customStatus)
    N->>N: validate token → (instanceId, episode, consumed message ids)
    N->>N: apply actions → newEvents[], outbox[], new status/output
    N->>FS: write large payloads (write-temp + fsync + rename)
    N->>DB: CREATE history chunk h|inst|exec|episode|attemptId (immutable)
    N->>DB: CAS(instance, v): append chunk id, status, output,<br/>customStatus, consumedIds += batch, outbox += new,<br/>lease = null, episode
    alt CAS succeeds
        N-->>W: CompleteTaskResponse (OK)
        DB-->>R: change event (instance updated)
        R->>DB: CREATE message / activity / timer docs (deterministic ids)
        R->>DB: CAS(instance): remove relayed outbox entries
        R->>DB: delete consumed message docs
    else CAS fails (lease lost / instance changed)
        N-->>W: NOT_FOUND (stale delivery) — work will be re-delivered
        Note over DB,FS: chunk + files are orphans → swept later
    end
```

Step by step:

1. **Validate the token.** Parse it ([§20](#20-leases-and-completion-tokens)). Load the instance and check that `lease.token == token`. If not, the lease expired and someone else owns the instance: return `NOT_FOUND`. If the token matches a completion that **already committed** (the worker is retrying after a lost response), return `OK` without doing anything. Detect that by comparing `episode` and the last committed token, which you keep on the instance as `lastCommittedToken`.
2. **Apply the actions** ([§5.3](#53-actions-and-their-effects)) in memory. This yields the new history events, new instance fields, and outbox entries. Give each outbox entry a **deterministic ID**: `o|{instanceId}|{executionId}|e{episode}|{index}`.
3. **Externalize** large values (event payloads, output, custom status) to the file system. The files aren't referenced yet, so a crash here leaves only orphans.
4. **`CREATE` the history chunk** for this episode, with a random attempt suffix so concurrent or failed attempts can't collide. It's invisible until referenced.
5. **Commit** with a single `CAS(instance, v)` that:
   - appends the chunk ID to `history.chunks` and updates `eventCount`,
   - sets status, output, failure, customStatus, `lastUpdatedAt`, `completedAt`, `traceContext`,
   - adds the processed message IDs to `inbox.consumedIds` (honoring `numEventsProcessed`),
   - appends the outbox entries,
   - clears the lease and sets `lastCommittedToken = token`.
6. **If the instance document is getting large** (big outbox, many chunk IDs), compact it. Fold old chunk IDs into a "chunk index" document written before the commit and referenced from the instance. Trim `consumedIds` to the dedupe window ([§21](#21-idempotency-and-deduplication)).
7. **Respond `OK`.** Everything after this point is driven by the change stream and is idempotent.

**Continue-as-new** fits the same pattern. Within one CAS, reset `executionId`, replace `history.chunks` with the new execution's first chunk (written in step 4), and put **only** the new execution's messages in the outbox. The relay runs the next episode as usual, so you don't need to loop in-process.

**Rewind** is also a single CAS: write one chunk containing `newHistory`, set `history.chunks = [thatChunk]` and `status = RUNNING`, and add a self-addressed `ExecutionRewound` to the outbox to restart execution, plus rewind messages for failed children.

### 18.5 The outbox relay

On each instance-document change that has a non-empty `outbox`:

1. For each entry, `CREATE` the target document with an ID derived from the outbox entry ID:
   - `activity` → activity document `a|{instanceId}|{executionId}|{taskId}`
   - `timer` → message document addressed to self, with `visibleAt = fireAt`
   - `message` (sub-orchestration start, `EventRaised`, completion to parent, entity message, terminate) → message document addressed to the target, with ID `m|{target}|from:{outboxId}`

   A `CREATE` that fails with "already exists" counts as success. That's what makes the relay idempotent.
2. `CAS(instance, v)` to remove the relayed entries. If the CAS fails, re-read the document and remove whatever is still there. Entries are only ever appended by commits and removed by the relay, so this converges.
3. Delete the message documents listed in `consumedIds` that are still present. This is safe because the consumption is recorded in the instance.

The relay may run on any node. Running it more than once is harmless. Ordering across targets isn't guaranteed, and the protocol doesn't require it, but per-target order is kept by the `seq` field.

### 18.6 Activities

1. **Dispatch.** The activity dispatcher receives the change event for the new `activity` document, or finds it in a catch-up scan of `visibleAt <= now AND (lease == null OR lease.expiresAt < now)`. It takes the lease with `CAS` and sends an `activityRequest` with `completionToken = lease.token`.
2. **Complete.** Validate the token against the activity document. Externalize a large result. `CREATE` the response message `m|{instanceId}|act:{executionId}:{taskId}` (deterministic, so duplicates collapse). Then delete the activity document. If the process crashes between those two steps, the activity is retried and its second completion tries to create the same message ID, which is a no-op.
3. **Abandon or lease expiry.** `CAS` to clear the lease and push `visibleAt` forward by a backoff.

Activities may run longer than the lease. Either use a generous lease for activities (minutes to hours), or renew it while the work item is outstanding on a live stream. Only expire a lease when the stream that holds it is gone.

### 18.7 Entities

The flow is the same as orchestrations, using the entity document:

- Dispatch takes the lease and builds `EntityRequest` from the queued operation messages. If the entity is locked, include only messages from the lock holder.
- Completion uses one `CAS` to write the new state, update `consumedIds` (for the processed prefix), and add outbox entries: responses to callers, `sendSignal`, `startNewOrchestration`, and `EntityLockGranted`.
- Lock requests are messages too. The entity's own commit grants or queues them, so lock state changes atomically with the entity.

## 19. Using the change stream

The change stream replaces polling everywhere:

| Consumer | Watches | Reaction |
| --- | --- | --- |
| Outbox relay | `instance` / `entity` updates where `outbox` is non-empty | [§18.5](#185-the-outbox-relay) |
| Orchestration and entity dispatchers | `message` inserts; `instance` / `entity` updates that clear a lease while messages remain | Mark the instance as ready in an in-memory ready set (per owned partition). Dispatch when a worker slot is free. |
| Activity dispatcher | `activity` inserts and lease releases | Add to the in-memory ready queue |
| Timer promoter | `message` inserts with `visibleAt > now` | Keep an in-memory min-heap of due times per owned partition. When one comes due, mark the target ready. Rebuild the heap on startup with a query. |
| Waiter hub | `instance` updates that change `status` | Complete pending `WaitForInstanceStart` / `WaitForInstanceCompletion` calls on this node. To avoid missing events, register the waiter **before** reading the current status, as the test host does. |
| Sweeper | Deletes of instances | Schedule file and orphan cleanup |

**Rules for robustness**

- **Treat change events as hints.** Re-read the document before acting. Events can be duplicated, arrive late, or be compacted.
- **Persist cursors** (in the `cursor` document) *after* handling an event, so handling is at least once.
- **Run a low-frequency catch-up scan** (for example every 30–60 seconds) per partition, using indexed queries: ready instances, due timers, expired leases. This covers missed events, cursor resets, and change-stream retention gaps.

## 20. Leases and completion tokens

The completion token must let the backend find, in O(1), the document and lease a completion belongs to, and reject stale ones:

```text
token = base64url( kind | hub | docId | leaseNonce | episode/attempt )   // optionally HMAC-signed
```

- `kind` is orchestration, activity, or entity. `docId` is the instance, activity, or entity document. `leaseNonce` is a random value stored in `lease.token` on the document.
- A completion is accepted only if the document's current `lease.token` equals the token, or if `lastCommittedToken` equals it (an idempotent retry).
- Sign the token, or at least make it unguessable, so one worker can't complete another's work by forging tokens.
- **Lease duration.** Orchestrations should normally finish quickly; start at about 1–5 minutes. Entities are similar. Activities are open-ended (see [§18.6](#186-activities)).
- **Renewal.** While the stream that received a work item is still connected, the dispatcher can renew the lease with `CAS` before it expires. Once the stream disconnects, stop renewing. The lease then expires and the work is re-delivered. This matches what the worker expects: work on a dead stream may still be completed through another connection until it is re-leased.

## 21. Idempotency and deduplication

Duplicates can come from three places, each handled differently:

| Source | Example | Defense |
| --- | --- | --- |
| Completion retries | The worker retries `CompleteOrchestratorTask` after a timeout, but the first attempt already committed | `lastCommittedToken` check → return `OK` |
| Relay re-runs | The relay crashes after creating messages but before trimming the outbox | Deterministic target IDs + `CREATE`, so re-creation is a no-op |
| Re-creation after consumption | The relay re-runs **after** the consumer already processed and deleted the message, so the `CREATE` succeeds again | (a) the consumer's `inbox.consumedIds` window rejects the ID; (b) **semantic dedupe against history** |

**Semantic dedupe** is the backstop and needs no time window. Before adding a message to `newEvents`, drop it if history already makes it redundant:

- `TaskCompleted` / `TaskFailed` with a `taskScheduledId` that already has a completion in history, or that has no matching `TaskScheduled`.
- `TimerFired` whose `timerId` already fired.
- `SubOrchestrationInstanceCompleted` / `Failed` already recorded for that `taskScheduledId`.
- `ExecutionStarted` for an `executionId` that is already started.
- `EntityOperationCompleted` / `Failed` / `EntityLockGranted` for a `requestId` / `criticalSectionId` already seen.

Only `EventRaised` (and client-initiated terminate, suspend, and resume) can't be deduped semantically. For those, the `consumedIds` window is authoritative. Size the window so it outlives the longest possible relay retry; something like the last *N* IDs or the last *T* hours is enough. Client-originated events are inserted directly, not through a relay, so they never get re-created.

Keep an index of the events in history, such as `completedTaskIds` and `firedTimerIds`, in the instance document, so these checks don't need to read the history chunks.

## 22. Large payloads on the file system

### 22.1 Why

Documents have a hard size limit, and history grows without bound. Inputs, outputs, activity results, event data, custom status, and entity state can each be megabytes. Keeping only small values inline keeps every document, and every CAS, small and fast.

### 22.2 Format and layout

- **Threshold:** inline anything up to *T* bytes (for example 16–64 KiB). Store anything larger as a file. Track a per-document budget too: if a commit would push the instance document over its budget, externalize the largest fields first.
- **Reference format** (stored in place of the value):

  ```jsonc
  { "ref": "fs:v1:orders/order-123/6f1c/01JB2Z...zst", "len": 3145728, "sha256": "...", "enc": "zstd" }
  ```

- **Directory layout:** `{root}/{hub}/{instanceId-hash-prefix}/{instanceId}/{executionId}/{ulid}.{enc}`. A per-instance directory makes purge a single recursive delete. The hash prefix keeps directories from getting too big.
- **Immutability:** a payload file is written once and never changed. New data means a new file with a new ULID.

### 22.3 Write and read protocol

1. **Write the file before the document that refers to it.** Write to `*.tmp`, `fsync`, rename atomically to the final name, then `fsync` the directory. Only after that does the document CAS reference it. A crash leaves at most an unreferenced file, never a dangling reference.
2. **Read:** resolve references when building work items and client responses. Check `len` and optionally `sha256`. Cache recently used payloads in memory, because history replay re-reads the same inputs on every episode.
3. **Never modify a referenced file.** Retries write new files. The old ones become orphans.
4. **Collect garbage** ([§23](#23-queries-purge-and-retention)) by reachability. A file is live if a live document references it. Files older than a grace period (for example 24 hours) that nothing references get deleted. To make the scan cheap, keep a per-instance manifest, or rely on the per-instance directory.

### 22.4 Two layers of externalization

Keep these two layers separate:

| Layer | Who externalizes | What the backend sees | Notes |
| --- | --- | --- | --- |
| **SDK-level** ([src/Extensions/AzureBlobPayloads](../src/Extensions/AzureBlobPayloads)) | A gRPC interceptor in the client and worker uploads values above `ThresholdBytes` (default 256 KiB, max 1 MiB) to Azure Blob Storage | Opaque strings like `blob:v2:https://...` | Store them as ordinary strings. Workers that announce `WORKER_CAPABILITY_LARGE_PAYLOADS` resolve them themselves. The backend must not interpret them. |
| **Backend-level** (this design, `fs:v1:`) | The backend, when storing | `fs:v1:` references in its own documents | **Resolve them before sending to a worker or client.** SDKs don't understand `fs:` tokens. |

You can optionally move the file system into the SDK layer too. `PayloadStore` is a public abstract class ([PayloadStore.cs](../src/Extensions/AzureBlobPayloads/PayloadStore/PayloadStore.cs)) with `UploadAsync`, `DownloadAsync`, `DeleteAsync`, and `IsKnownPayloadToken`. The DI helpers register it with `TryAddSingleton`, so a custom store registered first wins. A file-system `PayloadStore` that the workers share would let the backend pass `fs:` tokens straight through to workers that announce `LARGE_PAYLOADS`, which avoids moving large values through the backend. Check how the extension validates `LargePayloadStorageOptions` before relying on this, because it currently assumes Blob Storage settings. Start with backend-level resolution, and treat pass-through as an optimization.

## 23. Queries, purge, and retention

### 23.1 Queries

- **Indexes:** `(hub, kind, status, createdAt)`, `(hub, kind, completedAt)`, `(hub, kind, instanceId)` for prefix queries, and `(hub, kind, lastModifiedAt)` for entities.
- **Continuation tokens:** encode the sort key of the last item returned (for example `createdAt|instanceId`) and continue with a range query. Never use offsets. They break when instances are inserted or purged during paging.
- `fetchInputsAndOutputs = false` means don't resolve payload references. Project those fields out.

### 23.2 Purge

For each target instance (a single ID, a filter page, or a batch of up to 500):

1. Check that it is terminal. If not, skip it (or return `FAILED_PRECONDITION` for a single-ID purge).
2. If `recursive`, add the children to the work list. Find them from the `SubOrchestrationInstanceCreated` events in the history index.
3. Delete in this order: history chunks, then the remaining message and activity documents, then **the instance document last**. Keep the instance as the anchor until everything else is gone, so a crash mid-purge can be resumed.
4. Write a `payload-tombstone` (or rely on the per-instance directory) and let the sweeper delete the files **after** the instance document is gone.
5. For filter purges, honor `timeout`: stop and return `isComplete = false` if time runs out.

### 23.3 Retention

An optional background job purges terminal instances older than a configured age, using the same procedure.

## 24. Scaling out

- **Stateless nodes behind a load balancer.** Workers and clients can connect to any node. Client RPCs need no affinity.
- **Partitioned ownership.** Hash `instanceId` into *P* partitions (for example 32–256). Each backend node claims partitions using `ownership` documents with leases (CAS plus expiry). A node consumes the change stream and runs dispatch, timers, and catch-up scans **only for its own partitions**. This bounds memory and avoids two nodes racing to lease the same instance. Leases still guarantee correctness if two nodes overlap.
- **Work routing.** A node can only send a work item to a worker stream that is connected **to that node**. If a node owns ready work but has no suitable stream, it can either:
  - give up the partition to a node that has streams (rebalance by connected-worker capacity), or
  - forward the work item to a peer that has a free slot (node-to-node RPC). The lease and token stay valid because they live in the database.

  The simplest workable start is one dispatcher node per partition and a rebalancer that avoids nodes with no workers.
- **Backpressure.** Count outstanding work items per stream and kind, and never exceed the worker's `maxConcurrent*` limits. When every slot is full, leave items ready. Don't lease them.
- **Hot instances.** A single busy orchestration is serial by design. The main risk is a large fan-in contending on `CAS(instance)`. Because the inbox is separate message documents, senders never contend. Only the single dispatcher writes the instance document, so CAS conflicts there are rare (they're mostly the relay trimming the outbox; retry those).

## 25. Failure scenarios

| Failure | Outcome |
| --- | --- |
| Worker crashes mid-episode | Its stream drops. The lease isn't renewed and expires. The instance gets re-leased with a new token, and the same inbox messages are re-delivered. A late completion with the old token gets `NOT_FOUND`. |
| Backend node crashes after the history chunk write, before the instance CAS | The chunk is never referenced, so it's an orphan. The lease expires and the episode is re-delivered. |
| Backend crashes after the instance CAS, before replying to the worker | The worker retries and hits the `lastCommittedToken` check, which returns `OK`. The outbox is relayed later from the change stream or the catch-up scan. |
| Relay crashes mid-relay | It re-runs. `CREATE` with deterministic IDs collapses the duplicates, and the history-based dedupe covers re-creation after consumption. |
| Change-stream gap or cursor loss | The catch-up scans find ready instances, due timers, expired leases, and non-empty outboxes. |
| File system unavailable | Writes of large values fail before any document commit. Return `UNAVAILABLE`, and the worker retries the completion. Reads fail work-item construction, so dispatch backs off. |
| Two nodes think they own a partition | Both try to lease. The CAS makes sure only one succeeds per instance. |
| Clock skew between nodes | Use the database's server time for `visibleAt` and lease expiry comparisons where possible. Otherwise allow a tolerance window, and never use a node's local clock for history timestamps on another node's work. |

## 26. Suggested delivery plan and testing

**Phase 1: core orchestration.** `Hello`, `GetWorkItems` (single node, many streams, health pings), `StartInstance`, `GetInstance`, `WaitFor*`, `RaiseEvent`, `Terminate`, `Suspend`/`Resume`, orchestration and activity work items, timers, sub-orchestrations, continue-as-new, `QueryInstances`, `PurgeInstances`, `StreamInstanceHistory`. Inline payloads only.

**Phase 2: robustness.** Lease expiry and renewal, abandon, dedupe, catch-up scans, file-system payloads and GC, `ListInstanceIds`, `RestartInstance`, recursive terminate and purge, `SkipGracefulOrchestrationTerminations`.

**Phase 3: entities (V2) and rewind.**

**Phase 4: scale-out.** Partition ownership, rebalancing, cross-node forwarding.

**Testing**

- **Conformance harness.** [test/Grpc.IntegrationTests/GrpcSidecarFixture.cs](../test/Grpc.IntegrationTests/GrpcSidecarFixture.cs) hosts a sidecar in-process and runs the real .NET client and worker against it. Swap `TaskHubGrpcServer` + `InMemoryOrchestrationService` for your backend's gRPC service and run [OrchestrationPatterns.cs](../test/Grpc.IntegrationTests/OrchestrationPatterns.cs), [GrpcDurableTaskClientIntegrationTests.cs](../test/Grpc.IntegrationTests/GrpcDurableTaskClientIntegrationTests.cs), [LargePayloadTests.cs](../test/Grpc.IntegrationTests/LargePayloadTests.cs), and the rest unchanged. [test/InProcessTestHost.Tests](../test/InProcessTestHost.Tests) has more scenarios: continue-as-new, concurrent timers, external events, purge, and work-item completion races.
- **Black-box reference.** When the behavior isn't clear from the proto, compare against the Durable Task Scheduler emulator. The repository's DTS-emulator tests ([DtsEmulatorFactAttribute.cs](../test/Grpc.IntegrationTests/DtsEmulatorFactAttribute.cs), [run-dts-emulator-tests.ps1](../test/Grpc.IntegrationTests/run-dts-emulator-tests.ps1)) show how to run it.
- **Fault injection.** Kill the worker or a backend node between each step of [§18.4](#184-completing-an-orchestration-episode), drop change events, and duplicate relay runs. Then assert that every orchestration still completes exactly once with the correct output, and that there are no duplicate activity results in history.
- **Other SDKs.** The protocol is shared by the Java, Python, JavaScript, and Go SDKs. Running at least one non-.NET sample catches .NET-specific assumptions.
