# The Durable Task gRPC Sidecar Protocol: A Guide for Backend Implementers

This guide has two parts:

1. **Part I: Protocol reference.** This part tells how the `TaskHubSidecarService` gRPC protocol operates. It is for engineers who make a new backend (a "sidecar"). Durable Task SDK clients and workers connect to this backend.
2. **Part II: Proposed architecture.** This part gives a design for a backend on a document database. The database has these properties:
   - Atomic writes for a single document.
   - Optimistic concurrency.
   - A change stream for create, update, and delete operations.
   - Large payloads that the database keeps as references to files on a file system.

The reference implementation for this guide is the in-process test host in this repository ([src/InProcessTestHost/Sidecar](../src/InProcessTestHost/Sidecar)). The test host makes some functions simpler than a production backend must make them, or it does not do them. This guide tells you about each of these differences.

**Sources**

| Source | Content |
| --- | --- |
| [src/Grpc/orchestrator_service.proto](../src/Grpc/orchestrator_service.proto) | The wire contract. This file is a copy from [microsoft/durabletask-protobuf](https://github.com/microsoft/durabletask-protobuf). Refer to [versions.txt](../src/Grpc/versions.txt). |
| [src/Grpc/durable-task-scheduler/large_payload_purge.proto](../src/Grpc/durable-task-scheduler/large_payload_purge.proto) | An optional contract to purge externalized payloads |
| [TaskHubGrpcServer.cs](../src/InProcessTestHost/Sidecar/Grpc/TaskHubGrpcServer.cs) | The server-side RPC procedures in the test host |
| [TaskOrchestrationDispatcher.cs](../src/InProcessTestHost/Sidecar/Dispatcher/TaskOrchestrationDispatcher.cs) | How the backend changes orchestrator actions into history events and messages |
| [InMemoryOrchestrationService.cs](../src/InProcessTestHost/Sidecar/InMemoryOrchestrationService.cs) | The instance store, the message delivery, and the queue of instances that are ready to run |
| [GrpcDurableTaskWorker.Processor.cs](../src/Worker/Grpc/GrpcDurableTaskWorker.Processor.cs) | The data that the .NET worker must receive from the server |
| [GrpcDurableTaskClient.cs](../src/Client/Grpc/GrpcDurableTaskClient.cs) | How the .NET client changes gRPC status codes into exceptions |
| [Dapr workflow protocol: Execution API](https://docs.dapr.io/contributing/protocol-reference/workflow-protocol/workflow-protocol-execution-api/) | A description of the same service from an independent implementation |
| [Task hubs (Microsoft Learn)](https://learn.microsoft.com/azure/durable-task/common/durable-task-hubs) | Task hubs, work items, episodes, and the data layout of the current storage providers |

---

## Contents

- [Part I: Protocol reference](#part-i-protocol-reference)
  - [1. Overview](#1-overview)
  - [2. Core concepts](#2-core-concepts)
  - [3. Wire conventions](#3-wire-conventions)
  - [4. The worker connection: `Hello` and `GetWorkItems`](#4-the-worker-connection-hello-and-getworkitems)
  - [5. Orchestration work items](#5-orchestration-work-items)
  - [6. Activity work items](#6-activity-work-items)
  - [7. Entity work items](#7-entity-work-items)
  - [8. Abandon work items](#8-abandon-work-items)
  - [9. Client (management) RPCs](#9-client-management-rpcs)
  - [10. History event catalog](#10-history-event-catalog)
  - [11. Runtime status state machine](#11-runtime-status-state-machine)
  - [12. End-to-end examples](#12-end-to-end-examples)
  - [13. Backend requirements](#13-backend-requirements)
  - [14. Limits of the in-process test host](#14-limits-of-the-in-process-test-host)
- [Part II: Proposed architecture for a document-database backend](#part-ii-proposed-architecture-for-a-document-database-backend)
  - [15. Assumptions and design goals](#15-assumptions-and-design-goals)
  - [16. Component overview](#16-component-overview)
  - [17. Data model](#17-data-model)
  - [18. Write protocols](#18-write-protocols)
  - [19. How to use the change stream](#19-how-to-use-the-change-stream)
  - [20. Leases and completion tokens](#20-leases-and-completion-tokens)
  - [21. Idempotency and deduplication](#21-idempotency-and-deduplication)
  - [22. Large payloads on the file system](#22-large-payloads-on-the-file-system)
  - [23. Queries, purge, and retention](#23-queries-purge-and-retention)
  - [24. Scale-out](#24-scale-out)
  - [25. Failure scenarios](#25-failure-scenarios)
  - [26. Delivery plan and tests](#26-delivery-plan-and-tests)

---

# Part I: Protocol reference

## 1. Overview

A Durable Task application has three roles:

| Role | Function | Connection to the backend |
| --- | --- | --- |
| **Client** | Application code. It starts, queries, signals, and manages orchestrations. | Unary RPCs (`StartInstance`, `GetInstance`, `RaiseEvent`, ...) |
| **Worker** | User code: orchestrators, activities, and entities | One long-lived server stream (`GetWorkItems`) and unary completion RPCs (`CompleteOrchestratorTask`, ...) |
| **Backend (sidecar)** | Durable state, message routing, timers, and scheduling | Implements `TaskHubSidecarService` |

The name "sidecar" comes from history. The backend can be a local process, a shared service, or a managed cloud service, for example the Durable Task Scheduler. The protocol is the same for all of these.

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

This is the most important design fact: **the worker has no state and does not store data.** The work item gives the worker all the data that it must have: the history and the new events. The worker runs the user code and returns a list of *actions*. The backend then does these steps:

1. It changes the actions into history events and outgoing messages.
2. It commits them atomically.
3. It selects the work that runs next.

## 2. Core concepts

| Concept | Meaning |
| --- | --- |
| **Task hub** | A logical namespace for instances, history, and pending work. One backend can have more than one task hub. Use `CreateTaskHub` and `DeleteTaskHub` to manage a task hub. Apps that share a task hub compete for its work. For this reason, give each app its own task hub ([Microsoft Learn](https://learn.microsoft.com/azure/durable-task/common/durable-task-hubs)). |
| **Instance** | One orchestration (or entity). The `instanceId` string identifies it. The client selects this string, or the backend generates it. |
| **Execution** | One generation of an instance. The `executionId` identifies it. `ContinueAsNew`, restart, and rewind start a new execution with the same `instanceId`. |
| **History** | The list of `HistoryEvent` items for the current execution. The backend only adds events to the end of this list. The worker *replays* the history to build the orchestrator state again in a deterministic sequence. |
| **Message** | An event for an instance that the instance did not process yet. Examples: `ExecutionStarted`, `TaskCompleted`, `TimerFired`, and `EventRaised`. After an episode processes a message, the message becomes part of the history. |
| **Episode** | One run of an orchestrator on its history and a batch of new messages. The episode stops when the orchestrator waits for data that it does not have yet. One episode is one orchestration work item. |
| **Work item** | A unit of work that the backend sends to a worker. A work item is one of these: an orchestration episode, one activity invocation, or a batch of entity operations. |
| **Completion token** | An opaque string that the backend attaches to each work item. The worker sends this token back when it completes or abandons the work item. The token identifies *this specific delivery*. |
| **Action** | An operation that an orchestrator requests (`ScheduleTask`, `CreateTimer`, `CompleteOrchestration`, ...). The worker returns the actions in `OrchestratorResponse.actions`. |

This diagram shows the relation between messages, history, and episodes:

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

All payloads (inputs, outputs, custom status, and event data) have the type `google.protobuf.StringValue`, not `string`. **"Not set" (null) and "empty string" are different values.** A null input and an input of `""` must stay different after a round trip. Store nullable fields in a format that keeps this difference.

Payloads are opaque text. Usually, the data converter of the SDK makes this text as JSON. **The backend does not parse payloads.** If large-payload externalization is on, a payload can be a token, for example `blob:v2:https://...` (refer to [§22](#22-large-payloads-on-the-file-system)). This token is also opaque to the backend.

### 3.2 Timestamps

`google.protobuf.Timestamp` values are in UTC. Set `HistoryEvent.timestamp` when the backend creates the event. Workers use history timestamps as the deterministic "current time" of the orchestrator. For example, `context.CurrentUtcDateTime` comes from `OrchestratorStarted.timestamp`. For this reason, **do not change a timestamp after the backend commits the event.**

### 3.3 Identifiers

- **Instance IDs.** The test host compares instance IDs without case sensitivity (`StringComparer.OrdinalIgnoreCase`). Select one rule and use it in all locations: storage keys, message routing, and queries. For a new backend, case-sensitive (ordinal) comparison is simpler and safer.
- **Entity instance IDs** have the format `@{name}@{key}`, for example `@counter@user-42`. The SDK changes entity names to lowercase. Entity names cannot contain `@` ([EntityInstanceId.cs](../src/Abstractions/Entities/EntityInstanceId.cs)).
- **Execution IDs.** The backend generates execution IDs. The test host uses `Guid.NewGuid().ToString("N")`.
- **Event IDs** (`HistoryEvent.eventId`). For an event that comes from an action, the event ID is the `id` of the action (the sequence number of the orchestrator). Activity, timer, and sub-orchestration responses refer to that ID through `taskScheduledId` or `timerId`. Events that do not come from an action use `-1`.
- **Completion tokens.** The backend creates completion tokens. They are opaque, case-sensitive strings. Refer to [§20](#20-leases-and-completion-tokens).

### 3.4 Status codes

The .NET client changes gRPC status codes into exceptions. Thus, the correct status codes are part of the contract:

| Condition | Status code | Result on the client |
| --- | --- | --- |
| `StartInstance` on an existing ID, and the reuse policy does not let the backend replace the instance in its current status | `ALREADY_EXISTS` | `OrchestrationAlreadyExistsException` |
| The request arguments are not valid | `INVALID_ARGUMENT` | `ArgumentException` (on `StartInstance`) |
| The instance does not exist (`RestartInstance`, `RewindInstance`, `StreamInstanceHistory`) | `NOT_FOUND` | `ArgumentException` |
| The operation is not valid in the current state. Examples: rewind of an instance that did not fail, purge of a running instance, restart of an instance that is not terminal. | `FAILED_PRECONDITION` | `InvalidOperationException` |
| The backend does not implement the feature | `UNIMPLEMENTED` | `NotImplementedException` (rewind, purge, large-payload purge) |
| The client cancelled the call, or the deadline expired | `CANCELLED` / `DEADLINE_EXCEEDED` | `OperationCanceledException` |
| The completion token is unknown | `NOT_FOUND` | The worker logs the error and stops the completion attempt |
| Temporary backend failure | `UNAVAILABLE`, `INTERNAL`, `UNKNOWN`, `DEADLINE_EXCEEDED` | **The worker tries the completion call again** with backoff ([Processor.ExecuteWithRetryAsync](../src/Worker/Grpc/GrpcDurableTaskWorker.Processor.cs)) |

The worker tries completion calls again after temporary errors. Thus, **each completion RPC must be idempotent for its completion token** (refer to [§21](#21-idempotency-and-deduplication)).

## 4. The worker connection: `Hello` and `GetWorkItems`

### 4.1 `Hello(Empty) → Empty`

`Hello` is a liveness handshake. The .NET worker calls it with a deadline before each `GetWorkItems` attempt. If this call returns `DEADLINE_EXCEEDED`, the worker identifies the channel as bad. After more failures, the worker creates the channel again.

Return a response immediately. You can also do a check of the authentication and of the task hub.

### 4.2 `GetWorkItems(GetWorkItemsRequest) → stream WorkItem`

This is the single long-lived connection of the worker. The backend **pushes** work items into the stream. The worker sends completions back as separate unary calls, not in this stream.

**Request fields**

| Field | Meaning for the backend |
| --- | --- |
| `maxConcurrentOrchestrationWorkItems` | The maximum number of outstanding orchestration work items on this connection. An outstanding work item is a work item that the backend sent and the worker did not complete or abandon yet. **Do not go above this limit.** It is the backpressure signal of the worker. |
| `maxConcurrentActivityWorkItems` | The same limit, for activities. |
| `maxConcurrentEntityWorkItems` | The same limit, for entity batches. |
| `capabilities` | The feature flags of the worker (refer to the subsequent table). |
| `workItemFilters` | Optional. Send only the orchestrations, activities, and entities whose name (and version, if the filter has a version) agrees with the filter. An empty filter, or no filter, means "all work items". |

**Capabilities**

| Capability | If the worker sends this capability, the backend can... |
| --- | --- |
| `WORKER_CAPABILITY_HISTORY_STREAMING` | Send an `OrchestratorRequest` with an empty `pastEvents` and with `requiresHistoryStreaming = true`. The worker then gets the history through `StreamInstanceHistory`. The .NET worker always sends this capability ([GrpcDurableTaskWorkerOptions.cs](../src/Worker/Grpc/GrpcDurableTaskWorkerOptions.cs)). |
| `WORKER_CAPABILITY_SCHEDULED_TASKS` | Send orchestration work items that a schedule starts. |
| `WORKER_CAPABILITY_LARGE_PAYLOADS` | Send payload *reference tokens* instead of inline data. The worker resolves these tokens through its `PayloadStore`. If the worker does not send this capability, all payloads must be inline. |

**Response stream**

`WorkItem` is a `oneof`:

| Case | Use |
| --- | --- |
| `orchestratorRequest` | One orchestration episode ([§5](#5-orchestration-work-items)) |
| `activityRequest` | One activity invocation ([§6](#6-activity-work-items)) |
| `entityRequestV2` | A batch of entity operations, in the newer model ([§7](#7-entity-work-items)) |
| `entityRequest` | A batch of entity operations, in the older model ([§7](#7-entity-work-items)) |
| `healthPing` | Heartbeat. It has no work. |

All work items, except `healthPing`, have a `completionToken` (field 10).

**Stream lifecycle rules**

- **Send a `healthPing` at intervals** when there is no other traffic, for example each 30 seconds. If a stream has no traffic for more time than its `SilentDisconnectTimeout`, the .NET worker closes the stream and connects again.
- **More than one worker can connect at the same time.** Each worker opens its own stream. A production backend must divide the work across all connected streams. The test host lets only one stream connect and rejects the other streams with `RESOURCE_EXHAUSTED`. Do not copy this behavior.
- **Serialize the writes to a gRPC stream.** The test host uses a `SemaphoreSlim` for this.
- **When a stream stops** (the client cancels it, or the transport breaks), the outstanding work items of that stream are in an unknown state. The worker can still complete them through a different connection. Do not immediately give them to a different worker. Let the lease expire (refer to [§20](#20-leases-and-completion-tokens)), or continue to accept completions for tokens that are still valid.
- **For a graceful shutdown or drain,** close the stream with the status `OK`. The worker connects again with backoff.
- **Delivery is at least once.** After a lease expires or a worker abandons a work item, the backend can send the same logical work again with a different completion token.

## 5. Orchestration work items

### 5.1 `OrchestratorRequest` (backend → worker)

| Field | Meaning |
| --- | --- |
| `instanceId`, `executionId` | The instance and the execution of this episode. |
| `pastEvents` | The committed history of the current execution, with the oldest event first. This list is empty if the backend uses history streaming. |
| `newEvents` | The events for this episode, in this sequence: first `OrchestratorStarted` (its timestamp is the "now" of this episode), then the dequeued messages. In the first episode, `ExecutionStarted` comes immediately after `OrchestratorStarted`. |
| `requiresHistoryStreaming` | `true` means: "`pastEvents` is not in the request. Call `StreamInstanceHistory` with `forWorkItemProcessing = true`." |
| `entityParameters.entityMessageReorderWindow` | Optional. For entities. |
| `orchestrationTraceContext` | The span ID and the start time of the tracing span of the orchestration. Earlier episodes return this value. Send the latest value back. |
| `properties` | Optional. Free-form metadata. |

**How to build `newEvents`** ([TaskOrchestrationDispatcher.ExecuteWorkItemAsync](../src/InProcessTestHost/Sidecar/Dispatcher/TaskOrchestrationDispatcher.cs)):

1. Add a new `OrchestratorStarted` event (event ID `-1`, timestamp = now).
2. Add the dequeued inbox messages after it. In a batch, put `ExecutionStarted` first. Then put the messages that have an execution ID. Then put the other messages (`FilterAndSortMessages`).
3. Remove the messages for an older execution, for example old activity results after `ContinueAsNew`. Remove the messages for a completed instance. Do not remove a new `ExecutionStarted` message, because it restarts the instance.
4. Do not create an episode for a message with a delivery time in the future. This rule applies to timers and to scheduled starts.

**History streaming** ([TaskHubGrpcServer.ExecuteOrchestrator](../src/InProcessTestHost/Sidecar/Grpc/TaskHubGrpcServer.cs)): The test host uses streaming when the serialized `pastEvents` are larger than 1 MiB. If `forWorkItemProcessing = true`, the stream must return **exactly the snapshot that the backend sent with the episode**. It must not return a newer committed state. Use the instance ID and the completion token as the key of this snapshot. You can also use the execution and the history length as the key.

### 5.2 `OrchestratorResponse` (worker → backend, through `CompleteOrchestratorTask`)

| Field | Meaning |
| --- | --- |
| `instanceId`, `completionToken` | These values must agree with the delivered work item. If they do not agree, return `INVALID_ARGUMENT`. If the token is unknown, return `NOT_FOUND`. |
| `actions` | The list of `OrchestratorAction` items, in sequence ([§5.3](#53-actions-and-their-effects)). |
| `customStatus` | The new custom status. Null means "no custom status". Store it on the instance. |
| `numEventsProcessed` | If this field has a value *N*, the worker processed only the first *N* events of `newEvents`. Keep the other events in the inbox for the next episode. If this field has no value, the worker processed all new events. |
| `orchestrationTraceContext` | Store this value. Send it back in the subsequent episodes. |
| `requiresHistory` | The worker did not receive the history that it must have. Send the episode again with the history. |
| `isPartial`, `chunkIndex` | **Deprecated chunking.** The test host rejects these fields with `INVALID_ARGUMENT` and fails the orchestration. We recommend the same behavior for a new backend. If the backend must support older SDKs, it can assemble the chunks before the commit. Note: the current .NET worker still divides responses that are larger than `CompleteOrchestrationWorkItemChunkSizeInBytes` into chunks, unless large-payload externalization is on. |

### 5.3 Actions and their effects

For each action, in sequence, the backend adds events to the history, makes outgoing messages, or does both. This is the most important function of the backend.

| Action | Events added to the history | Messages that the backend makes |
| --- | --- | --- |
| `scheduleTask` | `TaskScheduled` (eventId = action.id; name, version, input, tags, trace context) | Activity task → activity queue. The result comes back as `TaskCompleted` or `TaskFailed` with `taskScheduledId` = action.id. |
| `createTimer` | `TimerCreated` (eventId = action.id, `fireAt`) | Delayed message `TimerFired { timerId = action.id, fireAt }` to **this instance**. The backend delivers it at `fireAt` or later. |
| `createSubOrchestration` | `SubOrchestrationInstanceCreated` (eventId = action.id, child instanceId, name, version, input) | `ExecutionStarted` → child instance, with `parentInstance = { taskScheduledId = action.id, name, version, orchestrationInstance = parent }` and a new execution ID. When the child completes, it sends `SubOrchestrationInstanceCompleted` or `SubOrchestrationInstanceFailed` to the parent with that `taskScheduledId`. |
| `sendEvent` | `EventSent` (eventId = action.id, target instanceId, name, input) | `EventRaised { name, input }` → target instance. |
| `sendEntityMessage` | The applicable entity event, as the action gives it | Entity message → target entity (refer to [§7](#7-entity-work-items)). |
| `terminateOrchestration` | No event. You can record the action if necessary. | `ExecutionTerminated { input = reason, recurse }` → target instance. |
| `completeOrchestration` (status `COMPLETED` / `FAILED` / `TERMINATED`) | `ExecutionCompleted { orchestrationStatus, result, failureDetails }` | If the instance has a parent: `SubOrchestrationInstanceCompleted { result }` (for `COMPLETED`) or `SubOrchestrationInstanceFailed { failureDetails }` (for the other statuses) → parent, with `taskScheduledId = parentInstance.taskScheduledId`. Tell all waiters that the instance is complete. |
| `completeOrchestration` (status `CONTINUED_AS_NEW`) | **Start a new execution.** Discard the old history. Generate a new execution ID. Write `OrchestratorStarted`. Then write `ExecutionStarted { input = result, name, version = newVersion ?? old version, tags, parentInstance kept }`. Then write each `carryoverEvents` entry (usually unprocessed `EventRaised` events). | Discard all messages from *earlier actions in the same response* (activities, timers, and messages to other instances). Then **immediately run a new episode** on the new execution. The test host does this in a loop in the process. A backend can also commit and put the instance in the queue again. |
| `rewindOrchestration` | **Replace** all of the history with `newHistory` (refer to [§12.6](#126-rewind)) | Send the instance again, so that it continues. |

Then do these steps:

1. Add `OrchestratorCompleted` (event ID `-1`) at the end of the events of the episode.
2. Update the instance record: the runtime status, the custom status, and `lastUpdatedTimestamp`. If the status is terminal, also update the output, the failure details, and `completedTimestamp`.
3. **Commit all of these changes atomically:** the history append, the instance record, the consumed inbox messages, and the new outgoing messages. If the commit fails, none of these changes can become visible. [§18.4](#184-complete-an-orchestration-episode) shows how to get this result without multi-document transactions.

Validate the actions while you apply them. Reject these actions (fail the orchestration, or return `INVALID_ARGUMENT`):

- A `scheduleTask` with an empty name.
- A `sendEvent` without a target.
- A `createSubOrchestration` without an instance ID.

**A response can have no actions.** This is usual when an orchestrator still waits for an event. In this case, commit the consumed events and the custom status.

### 5.4 Terminal statuses through actions

The backend does not run user code. Thus, termination also goes through the worker:

- **Terminate:** The backend delivers `ExecutionTerminated` as a new event. The worker replies with `completeOrchestration(status = TERMINATED)`. A backend can also set the instance to terminated directly, without an episode. This is useful when no worker is available for that orchestrator. `SkipGracefulOrchestrationTerminations` is for this case.
- **Failure:** The worker returns `completeOrchestration(status = FAILED, failureDetails)` in these conditions:
  - The user code throws an exception.
  - The orchestrator is not registered (`OrchestratorTaskNotFound`).
  - The version does not agree, and the strategy is `VersionFailureStrategy.Fail`.

## 6. Activity work items

### 6.1 `ActivityRequest` (backend → worker)

| Field | Source |
| --- | --- |
| `name`, `version`, `input`, `tags`, `parentTraceContext` | The `TaskScheduled` event |
| `taskId` | `TaskScheduled.eventId` (the action ID of the orchestrator) |
| `orchestrationInstance` | `{ instanceId, executionId }` of the orchestration that scheduled the activity |

### 6.2 `ActivityResponse` (worker → backend, through `CompleteActivityTask`)

| Field | Meaning |
| --- | --- |
| `instanceId`, `taskId`, `completionToken` | These values must agree with the delivery. The test host does a check of all three fields. |
| `result` | Has a value if the activity is successful. |
| `failureDetails` | Has a value if the activity failed. If this field has a value, the result is a failure, also when `result` has a value. |

Result: delete the activity task. Then send one message to the orchestration. Use the `instanceId` **and** the `executionId` from the request:

- `TaskCompleted { taskScheduledId = taskId, result }`, or
- `TaskFailed { taskScheduledId = taskId, failureDetails }`.

The orchestrator applies the retry policies. (The SDK schedules a retry timer and a new `TaskScheduled`.) The backend does not try failed activities again. The backend delivers an activity again only if the worker **abandoned** it or **its lease expired**.

## 7. Entity work items

Entities are durable actors. Each entity has a name, a key, and a serialized state. An entity processes operations one at a time. There are two wire models. **The configuration of the worker must agree with the backend.**

| | V1 (`entityRequest` / `EntityBatchRequest`) | V2 (`entityRequestV2` / `EntityRequest`) |
| --- | --- | --- |
| Users | DT Core-style backends | The Durable Task Scheduler. We recommend V2 for a new backend. |
| Format of the operations | `OperationRequest` list | `HistoryEvent` list (`entityOperationSignaled` / `entityOperationCalled`) |
| Communication between orchestrations and entities | `sendEvent` actions to `@name@key` instances. The event names and data have a JSON encoding (the legacy DT Core encoding). | Explicit `sendEntityMessage` actions and entity history events |
| Management of locks and critical sections | Entity code in the SDK | **The backend** |
| Worker setting (.NET) | Default | `GrpcDurableTaskWorkerOptions.ConfigureForAzureManaged()` sets `ConvertOrchestrationEntityEvents` and `InsertEntityUnlocksOnCompletion` ([InternalOptionsExtensions.cs](../src/Worker/Grpc/Internal/InternalOptionsExtensions.cs)) |

### 7.1 V2 entity flow (recommended)

**From an orchestration** (`sendEntityMessage` action):

| Message | Meaning | Backend responsibility |
| --- | --- | --- |
| `entityOperationSignaled` | One-way operation | Put the operation in the queue of the entity. Do not deliver it before `scheduledTime`. |
| `entityOperationCalled` | Request/response operation, with `parentInstanceId` and `parentExecutionId` | Put the operation in the queue. After the operation runs, send `EntityOperationCompleted { requestId, output }` or `EntityOperationFailed { requestId, failureDetails }` to the parent orchestration. |
| `entityLockRequested` | Start a critical section on `lockSet` (sorted entity IDs) | Get the locks in the sequence of `lockSet`. A locked entity accepts operations only from the lock holder (`lockedBy`). When the orchestration has all the locks, send `EntityLockGranted { criticalSectionId }` to the orchestration. |
| `entityUnlockSent` | Stop the critical section | Release the lock on `targetInstanceId`. If the orchestration completes while it holds locks, the .NET worker adds the unlocks automatically (`InsertEntityUnlocksOnCompletion`). |

**From a client:** `SignalEntity { instanceId, name (operation), input, requestId, scheduledTime }` puts a signal in the queue.

**Dispatch:** When an entity has operations in its queue and does not run, send this work item:

```text
WorkItem.entityRequestV2 = EntityRequest {
  instanceId, executionId,
  entityState,            // null if the entity does not exist yet
  operationRequests[]     // HistoryEvents: entityOperationSignaled / entityOperationCalled
}
```

**Completion** (`CompleteEntityTask(EntityBatchResult)`):

| Field | Meaning |
| --- | --- |
| `results[i]` | The result of operation *i* (success or failure). The list can have **fewer** results than the number of operations that the backend sent. Keep the other operations in the queue. |
| `operationInfos[i]` | `requestId` and `responseDestination` (null for signals). This field tells you where to send each result. |
| `actions` | `sendSignal` (send a signal to a different entity, with an optional schedule) and `startNewOrchestration` (start an orchestration and do not wait for it) |
| `entityState` | The new serialized state. **Null means that the operations deleted the entity.** |
| `failureDetails` | A framework failure. **Do not commit the batch.** Abandon the batch and try it again later. |
| `requiresState` | The worker did not receive the state that it must have. Send the batch again with the state. |

Commit these items atomically: the new state, the removal of the processed operations from the queue, the response messages, and the action messages.

## 8. Abandon work items

`AbandonTaskOrchestratorWorkItem`, `AbandonTaskActivityWorkItem`, and `AbandonTaskEntityWorkItem` each take a `completionToken`. The worker calls these RPCs in these conditions:

- An unexpected local error occurred.
- An orchestration filter rejected the instance.
- The version did not agree, and the strategy is `VersionFailureStrategy.Reject`.

Result: release the lease and make the work available again. If possible, add a short delay, so that the same worker does not immediately get the work again. **Do not commit data from the abandoned execution.** The inbox messages stay in the inbox.

## 9. Client (management) RPCs

| RPC | Semantics that a backend must implement |
| --- | --- |
| `StartInstance(CreateInstanceRequest)` | Create the instance with the status `PENDING`. Put `ExecutionStarted { name, version, input, tags, parentTraceContext, scheduledStartTimestamp, orchestrationInstance = { instanceId, new executionId } }` in the queue. If `instanceId` is empty, generate an ID. **Reuse policy:** `orchestrationIdReusePolicy.replaceableStatus` is a list of the *current* statuses that the backend can overwrite. If the instance exists in a different status, return `ALREADY_EXISTS`. If there is no policy, the test host does no check and always overwrites the instance ([ProtoUtils.ConvertReusePolicyToDedupeStatuses](../src/Client/Grpc/ProtoUtils.cs) returns `null`). For a real backend, this default is safer: reject the request when the instance is `PENDING`, `RUNNING`, or `SUSPENDED`, and replace the instance when it is terminal. A replacement discards the old history. `scheduledStartTimestamp` delays the first episode. The RPC returns `instanceId`. |
| `GetInstance(GetInstanceRequest)` | If the instance is unknown, return `exists = false`. If not, return `OrchestrationState`. Return `input`, `output`, `customStatus`, and `failureDetails` **only if** `getInputsAndOutputs` is set. Fill all metadata fields: `name`, `version`, status, the created, lastUpdated, completed, and scheduledStart timestamps, `executionId`, `parentInstanceId`, and `tags`. The test host leaves some of these fields empty. |
| `WaitForInstanceStart(GetInstanceRequest)` | Wait until the instance exists and its status is not `PENDING`. Also stop when the client cancels the call or the deadline expires. Then return the same data as `GetInstance`. If possible, use change notifications instead of polling. (The test host polls each 500 ms.) |
| `WaitForInstanceCompletion(GetInstanceRequest)` | Wait until the status is terminal (`COMPLETED`, `FAILED`, `TERMINATED`, `CANCELED`). The client can also use its own deadline. |
| `RaiseEvent(RaiseEventRequest)` | Put `EventRaised { name, input }` in the queue of the instance. The .NET client has no special mapping for an unknown instance. Return `NOT_FOUND`, or keep the event until the instance starts. Write your selection in the documentation of your backend. |
| `TerminateInstance(TerminateRequest)` | Put `ExecutionTerminated { input = output, recurse = recursive }` in the queue. If `recursive` is set, also terminate the running sub-orchestrations. Do not change terminal instances. |
| `SuspendInstance` / `ResumeInstance` | Put `ExecutionSuspended` or `ExecutionResumed { input = reason }` in the queue. While the instance is suspended, the worker keeps the other events in a buffer. When the episode with the event commits, the backend sets the status to `SUSPENDED` or `RUNNING`. |
| `RewindInstance(RewindInstanceRequest)` | Only for `FAILED` instances. For other statuses, return `FAILED_PRECONDITION`. For an unknown instance, return `NOT_FOUND`. Refer to [§12.6](#126-rewind). If the backend does not support rewind, return `UNIMPLEMENTED`. |
| `RestartInstance(RestartInstanceRequest)` | Only for terminal instances. For other statuses, return `FAILED_PRECONDITION`. For an unknown instance, return `NOT_FOUND`. Start a new execution with the original name, version, and input. Use the same ID or a new ID (`restartWithNewInstanceId`). Return the instance ID that the backend used. |
| `QueryInstances(QueryInstancesRequest)` | Filter by `runtimeStatus[]`, `createdTimeFrom/To`, and `instanceIdPrefix`. Use `maxInstanceCount` and an opaque `continuationToken` for the pages. Return payloads only if `fetchInputsAndOutputs` is set. Return a `continuationToken` that is not null only if more results can exist. |
| `ListInstanceIds(ListInstanceIdsRequest)` | Return pages of instance IDs. Filter by `runtimeStatus[]` and by a range of **completion** times. `lastInstanceKey` is the cursor for the pages. |
| `PurgeInstances(PurgeInstancesRequest)` | `oneof`: a single `instanceId`, a `purgeInstanceFilter` (creation-time range, statuses, optional `timeout`), or an `instanceBatch` (a maximum of 500 IDs). Delete **terminal** instances only, with their history, inbox, and stored payloads. `recursive` also purges sub-orchestrations. Return `deletedInstanceCount`. If the purge stopped because of the timeout, set `isComplete = false`. The client then calls the RPC again. |
| `StreamInstanceHistory(StreamInstanceHistoryRequest)` | Stream the `HistoryChunk` items of the requested execution. If `executionId` is empty, use the latest execution. If the instance is unknown, return `NOT_FOUND`. For `forWorkItemProcessing`, refer to [§5.1](#51-orchestratorrequest-backend--worker). Keep the chunks much smaller than the gRPC message limit. The test host uses 256 KiB. |
| `CreateTaskHub(recreateIfExists)` / `DeleteTaskHub` | Create or remove the storage of the task hub. |
| `SkipGracefulOrchestrationTerminations` | Set a maximum of 500 instances to `TERMINATED` directly in storage, without an episode. Return the IDs that the backend could not terminate. These are instances that are already terminal, that hold entity locks, that are not orchestrations, or that do not exist. |
| `SignalEntity` | Refer to [§7.1](#71-v2-entity-flow-recommended). |
| `GetEntity(instanceId, includeState)` | `EntityMetadata { instanceId, lastModifiedTime, backlogQueueSize, lockedBy, serializedState? }` |
| `QueryEntities(EntityQuery)` | Filter by ID prefix and by a range of last-modified times. The results have pages. `includeTransient` also returns entities that have no state but have queued work or locks. |
| `CleanEntityStorage` | Remove empty entities (`removeEmptyEntities`). Release the locks of orchestrations that stopped (`releaseOrphanedLocks`). The results have pages. |

The optional **`LargePayloadPurge`** service ([large_payload_purge.proto](../src/Grpc/durable-task-scheduler/large_payload_purge.proto)) lets a backend give blob deletion to workers. This is useful when the SDK externalizes payloads into storage that only the worker can access. If the backend owns the payload store, as in [§22](#22-large-payloads-on-the-file-system), this service is not necessary. Return `UNIMPLEMENTED`.

## 10. History event catalog

The "Origin" column tells which component creates each event:

- **A**: The backend creates the event from an action.
- **M**: The event comes as a message. It goes into the history when an episode processes it.
- **B**: The backend creates the event independently.

| Event | Origin | Key fields | Notes |
| --- | --- | --- | --- |
| `orchestratorStarted` | B | timestamp | The first event of each episode. Its timestamp is the "now" of the orchestrator. |
| `orchestratorCompleted` | B | — | The last event of each committed episode |
| `executionStarted` | M | name, version, input, orchestrationInstance, parentInstance, scheduledStartTimestamp, parentTraceContext, orchestrationSpanID, tags | The first real event of an execution |
| `executionCompleted` | A | orchestrationStatus, result, failureDetails | Terminal |
| `executionTerminated` | M | input (reason), recurse | |
| `executionSuspended` / `executionResumed` | M | input (reason) | |
| `executionRewound` | M | reason, and the parent fields for the rewind of a sub-orchestration | Refer to [§12.6](#126-rewind) |
| `taskScheduled` | A | name, version, input, tags, parentTraceContext | eventId = action id |
| `taskCompleted` / `taskFailed` | M | taskScheduledId, result / failureDetails | |
| `timerCreated` | A | fireAt | eventId = action id |
| `timerFired` | M | fireAt, timerId | The backend delivers it at `fireAt` or later |
| `subOrchestrationInstanceCreated` | A | instanceId, name, version, input, tags | eventId = action id |
| `subOrchestrationInstanceCompleted` / `Failed` | M | taskScheduledId, result / failureDetails | |
| `eventSent` | A | instanceId, name, input | |
| `eventRaised` | M | name, input | |
| `continueAsNew` | — | input | Legacy. Current SDKs do not make this event. |
| `genericEvent`, `historyState` | — | | Seldom used, or legacy |
| `entityOperationSignaled` / `Called` | A (orchestration side) / M (entity side) | requestId, operation, input, scheduledTime, parent / target IDs | Some fields have values only in messages. Other fields have values only in histories. Refer to the comments in the proto file. |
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

`CONTINUED_AS_NEW` is a status only for a short time in an episode, before the next execution starts. `CANCELED` has a definition, but current SDKs do not use it.

## 12. End-to-end examples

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

If the two results of a fan-out are both in the inbox, one episode can process them together. The backend selects how to put messages into batches for episodes.

### 12.2 Durable timer

1. The worker returns `createTimer#3 { fireAt = T }`.
2. The backend adds `TimerCreated#3` to the history. It stores a delayed message `TimerFired { timerId = 3, fireAt = T }` that becomes visible at `T`.
3. At `T` or later, the message starts an episode with `newEvents = [OrchestratorStarted, TimerFired#3]`.

Timers must stay available after a backend restart. Thus, persist them. Do not keep timers only in memory. (The test host uses `Task.Delay`.)

### 12.3 Sub-orchestration

1. The parent returns `createSubOrchestration#5 { instanceId = "child", name, input }`.
2. The backend adds `SubOrchestrationInstanceCreated#5` to the history of the parent. It puts `ExecutionStarted { parentInstance = { taskScheduledId = 5, orchestrationInstance = parent } }` in the queue of `child`.
3. When the child completes, its completion action makes `SubOrchestrationInstanceCompleted { taskScheduledId = 5, result }` for the parent.
4. If `child` already exists and runs, fail the task of the parent with `SubOrchestrationInstanceFailed`. Do not take control of the existing instance.

### 12.4 External events

`RaiseEvent` (from a client) or `sendEvent` (from a different orchestration) puts `EventRaised { name, input }` in the inbox of the target. The orchestrator SDK finds the pending `WaitForExternalEvent` with the same name, or it keeps the event in a buffer. If the orchestration calls `ContinueAsNew(preserveUnprocessedEvents: true)`, the buffered events come back as `carryoverEvents`. The test host also adds the `EventRaised` messages that an instance sends to itself during continue-as-new.

### 12.5 Continue-as-new

The response has `completeOrchestration { status = CONTINUED_AS_NEW, result = newInput, newVersion?, carryoverEvents[] }`. The backend does these steps:

1. It discards all other outgoing messages from this response.
2. It starts a new execution with a new `executionId`. The history changes to `[OrchestratorStarted, ExecutionStarted(newInput), ...carryoverEvents]`.
3. It runs the next episode immediately.

The backend discards messages for the old `executionId` that come later, for example late activity results.

### 12.6 Rewind

Rewind is a handshake in two steps ([RewindOrchestrationHandler.cs](../src/Worker/Grpc/RewindOrchestrationHandler.cs)):

1. The client calls `RewindInstance(id, reason)`. The instance must be `FAILED`. The backend puts `ExecutionRewound { reason }` in the queue. It sends an episode with **exactly** these `newEvents`: `[OrchestratorStarted, ExecutionRewound]`. `pastEvents` still contains the failed history, with `ExecutionCompleted(FAILED)`.
2. The worker returns one `rewindOrchestration { newHistory }` action. The worker removed these events from the new history: the failed tasks, the failed sub-orchestrations, their `TaskScheduled` entries, and `ExecutionCompleted`. The `ExecutionStarted` event in the new history has a **new execution ID**.
3. The backend **replaces** the history with `newHistory` and sets the status to `RUNNING` again. Then it does these steps:
   - It sends a new episode, so that the failed activities run again.
   - It sends rewinds to the failed sub-orchestrations. In their `ExecutionRewound` events, it sets `parentExecutionId`, `instanceId`, and `parentTraceContext`.
4. If the backend delivers a second `ExecutionRewound` on a history without `ExecutionCompleted`, the execution continues as usual.

This flow is the most complex. Implement it last. If possible, test it against the DTS emulator ([test/Grpc.IntegrationTests/DtsRewindIntegrationTests.cs](../test/Grpc.IntegrationTests/DtsRewindIntegrationTests.cs)).

## 13. Backend requirements

1. **One active episode for each instance.** Do not send two orchestration work items for the same instance at the same time. This rule also applies to entities.
2. **Atomic episode commit.** The history append, the status, the consumed inbox messages, and the new messages become visible together. If the commit fails, none of them become visible.
3. **Deterministic replay of episodes.** `pastEvents` must be exactly the committed events, in the same sequence, with the original timestamps.
4. **At-least-once delivery, exactly-once effect.** The backend can deliver work again. It must not commit two results for the same delivery. Validate tokens and remove duplicate messages ([§21](#21-idempotency-and-deduplication)).
5. **Durable timers and scheduled starts.**
6. **Execution scope.** Send responses with their `executionId`. Discard old responses.
7. **Obey the limits of the worker:** the concurrency limits, the work-item filters, and the capabilities in `GetWorkItemsRequest`.
8. **Keep the stream alive** with `healthPing` messages. Accept reconnections.
9. **Keep nullable strings nullable.** Do not parse payloads.
10. **Use the status codes in [§3.4](#34-status-codes)**, so that the SDK throws the correct exceptions.
11. **Lease expiry.** If a worker stops during an episode, the backend must deliver the work again after some time.
12. **Parent notification.** Each terminal sub-orchestration sends its result to its parent. There are two exceptions: a purge removed the sub-orchestration, or the parent is terminated.

## 14. Limits of the in-process test host

The test host is a good guide to the *message flow*, but it is for tests. Do not copy these simplifications:

| Area | Test host behavior | Production requirement |
| --- | --- | --- |
| Durability | All data is in memory. Timers use `Task.Delay`. | Persist all state, messages, and timers. |
| Workers | Only one `GetWorkItems` stream | Many workers, with the load divided across them |
| Leases | `LockedUntilUtc = DateTime.MaxValue`. No renewal and no expiry. | Leases that expire and that you can renew ([§20](#20-leases-and-completion-tokens)) |
| Abandon RPCs | Return immediately and do nothing. The pending work stays pending until the process restarts. | Release the lease and put the work in the queue again. |
| Entities | Not implemented. `CompleteEntityTask`, `SignalEntity`, `GetEntity`, `QueryEntities`, `CleanEntityStorage`, and `AbandonTaskEntityWorkItem` return `UNIMPLEMENTED`. | Implement V2 ([§7](#7-entity-work-items)). |
| Actions without effect | The test host logs `terminateOrchestration`, `sendEntityMessage`, and `rewindOrchestration`, and does nothing more. | Implement them. |
| Missing RPCs | `RewindInstance`, `ListInstanceIds`, and `SkipGracefulOrchestrationTerminations` return `UNIMPLEMENTED`. | Implement them. If you do not implement them, return `UNIMPLEMENTED`. |
| Recursive terminate and purge | The test host does not use the `recursive` flags. | Follow the parent and child links. |
| Purge by `instanceBatch` | Not supported | Supported |
| `GetInstance` fields | `version`, `executionId`, `completedTimestamp`, `parentInstanceId`, and `scheduledStartTimestamp` are empty. | Fill all of these fields. |
| Message deduplication | None (`TODO` in `FilterAndSortMessages`) | Necessary |
| Query pages | An index into a dictionary snapshot | A stable, sorted cursor |

---

# Part II: Proposed architecture for a document-database backend

## 15. Assumptions and design goals

**Properties of the database**

| Capability | Assumption |
| --- | --- |
| Atomicity | A single document write (insert, replace, patch, or delete) is atomic. **There are no multi-document transactions.** |
| Concurrency control | Each document has a version or an ETag. A write can have a condition, for example "replace only if version = v" or "create only if the document does not exist". |
| Change stream | A sorted stream of insert, update, and delete events, at least for each partition. The stream has a cursor that lets you continue after a stop. Delivery is at least once. |
| Queries | Secondary indexes on some fields, for example `(kind, status, createdAt)`. |
| Document size | There is a maximum size, usually 1–16 MB. Large values must be outside the document. |
| Large values | A file system keeps the large values. All backend nodes can access this file system, for example a shared or network file system. Documents keep references to the files. |

**Design goals**

1. Satisfy all requirements in [§13](#13-backend-requirements). The most important requirement is the **atomic episode commit**. Use only single-document atomicity.
2. Use change events instead of polling.
3. Scale out horizontally: more than one backend node, and many workers.
4. Keep document sizes in a limit, for all history lengths and payload sizes.

**The core idea.** The **instance document is the unit of atomicity**. An episode commit must change some data together. Put all of that data into one conditional write of the instance document. This data contains an **outbox** of the new messages. All other data is in one of these two groups:

- **Written before the commit, and immutable:** history chunks and payload files. They become visible only when the instance document refers to them.
- **Derived after the commit, and idempotent:** message fan-out, activity tasks, timers, and index updates. The change stream controls all of these.

This is the *transactional outbox* pattern, applied to each instance.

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
| gRPC front end | Implements the RPCs. It is thin: it validates the requests and changes them into store operations. |
| Connection manager | Records the worker streams, their capabilities, their filters, and their free slots for each kind of work. Serializes the writes to each stream. Sends `healthPing` messages. |
| Dispatchers | Find ready work (from change events, and from a periodic catch-up scan). Get a lease. Build the work item. Send it to a worker stream that has a free slot. |
| Outbox relay | Reads the changes to instance documents. Changes the outbox entries into message, activity, and timer documents (idempotently). Then removes the entries from the outbox. |
| Timer promoter | Makes delayed messages ready when their time comes. |
| Waiter hub | Completes the `WaitForInstanceStart` and `WaitForInstanceCompletion` calls from change events. |
| Sweeper / GC | Expires leases. Removes orphaned chunks and files. Runs purge and retention. |
| Payload service | Moves large values to the file system and resolves references. |

All components are stateless, except for the change-stream cursors and the leases. The cursors and the leases are also in the database ([§24](#24-scale-out)).

## 17. Data model

All documents have these fields: `hub` (task hub name), `id`, `kind`, and the version or ETag of the database (shown as `_v`). If the database supports partition keys, use `instanceId` as the partition key. Then all documents of an instance are in the same partition.

### 17.1 Instance document (`kind: "instance"`): the unit of atomicity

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

  // History: a sorted list of immutable chunk IDs (refer to 17.2). Only the chunks in this list are part of the history.
  "history": { "chunks": ["h|order-123|6f1c|0|a1b2", "h|order-123|6f1c|1|c3d4"], "eventCount": 9 },

  // Inbox records (refer to 17.3 and 21)
  "inbox": {
    "consumedIds": ["m|...", "m|..."],    // dedupe window with a size limit
    "pendingCount": 0                     // shows if there is work; the value can be old
  },

  // Transactional outbox: the episode commit writes it atomically. The relay removes the entries.
  "outbox": [
    { "oid": "o|order-123|6f1c|e7|0", "type": "activity", "taskId": 0, "name": "Charge", "input": {"ref":"fs:v1:..."} },
    { "oid": "o|order-123|6f1c|e7|1", "type": "timer", "timerId": 1, "fireAt": "2026-10-26T11:00:00Z" }
  ],

  // Lease for the single active episode (refer to 20)
  "lease": { "owner": "node-3", "token": "ord|order-123|e7|9f8e", "episode": 7, "expiresAt": "2026-10-26T10:05:05Z" },
  "episode": 7,                           // episode counter; the value only increases

  "_v": "0x8D..."
}
```

### 17.2 History chunk (`kind: "history"`): immutable, insert-only

```jsonc
{
  "id": "h|order-123|6f1c|1|c3d4",        // instance | execution | episode | random attempt ID
  "kind": "history",
  "instanceId": "order-123",
  "executionId": "6f1c...",
  "episode": 1,
  "events": [ /* HistoryEvent as protobuf JSON or protobuf binary (base64). Large payload fields are references. */ ]
}
```

A chunk becomes part of the history **only** after `instance.history.chunks` contains its ID. A chunk that is not in the list is an orphan from a failed commit. The sweeper deletes orphans after a grace period.

Store events in protobuf format (binary, or the canonical protobuf JSON mapping). Then the backend can send `pastEvents` without a conversion through a different object model.

### 17.3 Message document (`kind: "message"`): the inbox, insert-only

```jsonc
{
  "id": "m|order-123|from:order-123:6f1c:e7:1",  // deterministic, refer to 21
  "kind": "message",
  "instanceId": "order-123",              // target
  "targetExecutionId": "6f1c...",         // null = any execution or the current execution
  "visibleAt": "2026-10-26T11:00:00Z",    // for timers and scheduled starts; "now" for usual messages
  "seq": 1730000000123,                   // sort hint (commit time of the source + index)
  "event": { "timerFired": { "timerId": 1, "fireAt": "..." }, "eventId": -1, "timestamp": "..." }
}
```

Messages are separate documents, not an array in the instance document of the target. Thus, senders (other instances, the activity completion path, and clients) **do not compete** for the version of the target. Senders only insert documents.

The target "consumes" messages: it adds their IDs to `inbox.consumedIds` in its own atomic commit. After this, the backend deletes the message documents. This is safe, because the instance already has a record of the consumption ([§21](#21-idempotency-and-deduplication)).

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
  "state": { "inline": "5" },             // null = the entity does not exist
  "lockedBy": null,                       // ID of the orchestration instance that holds the lock
  "lockQueue": [],                        // pending lock requests (criticalSectionId, position, lockSet, parent)
  "inbox": { "consumedIds": [] },
  "outbox": [],
  "lease": null, "lastModifiedAt": "...", "_v": "..."
}
```

Entity operations are message documents for the entity, the same as orchestration messages. The entity document uses the same commit-with-outbox pattern as the instance document.

### 17.6 Other documents

| Kind | Purpose |
| --- | --- |
| `hub` | Task hub metadata and settings. `CreateTaskHub` creates this document. |
| `cursor` | The saved change-stream position for each consumer group or partition |
| `ownership` | The backend node that owns each partition ([§24](#24-scale-out)) |
| `payload-tombstone` | File references to delete after a purge ([§23](#23-queries-purge-and-retention)) |

## 18. Write protocols

In this section, `CAS(doc, v)` means "conditional replace, if the version is `v`". `CREATE` means "insert only if the ID does not exist".

### 18.1 `StartInstance`

1. If the input is large, externalize it ([§22](#22-large-payloads-on-the-file-system)).
2. Read `inst|{id}`.
   - **If the document does not exist:** `CREATE` the instance document with `status = PENDING`, a new `executionId`, and `outbox = [ExecutionStarted → self]`. If the create fails because the ID exists now, read the document again and apply the reuse policy.
   - **If the document exists:** Do a check of `replaceableStatus` (or of the default rule). If the policy lets you replace the instance, `CAS` the document to a new `PENDING` state. The new state has a new `executionId`, an empty `history.chunks`, an outbox with only `ExecutionStarted`, and no lease. The old history chunks become orphans, and the GC removes them. If the policy does not let you replace the instance, return `ALREADY_EXISTS`.
3. The relay changes the `ExecutionStarted` outbox entry into a message document, with `visibleAt = scheduledStartTimestamp ?? now`.

> Another possible procedure for step 2: write the `ExecutionStarted` message directly, then create the instance. But if the message is in the outbox, a crash cannot leave a `PENDING` instance without a start message.

### 18.2 `RaiseEvent`, `TerminateInstance`, `SuspendInstance`, `ResumeInstance`, `SignalEntity`

`CREATE` one message document for the target. If the client gives an idempotency key, the message ID contains it (`requestId` for entities). If not, the message ID contains a new ULID. These RPCs do not write the instance document. Thus, they do not conflict with a running episode.

### 18.3 Dispatch an orchestration episode

An instance is **ready** when all of these conditions are true:

- It has visible messages that it did not consume.
- It has no lease, or its lease expired.
- It is not terminal. Exception: an `ExecutionStarted` message that restarts the instance.

Do these steps:

1. A change event tells the dispatcher that owns the partition that the instance can be ready ([§19](#19-how-to-use-the-change-stream)). The change event is a new message document, or an instance commit that left messages in the inbox.
2. **Get the lease:** `CAS(instance, v)` and set `lease = { owner, token = new, episode = episode + 1, expiresAt = now + leaseDuration }`. If the CAS fails, a different node has the instance, or the instance changed. Read the instance again and examine it again.
3. Load the history: read the chunks in `history.chunks` with one batch read. Build `pastEvents`.
4. Load the inbox: query the `message` documents for `instanceId` where `visibleAt <= now` and `id ∉ inbox.consumedIds`, sorted by `seq`. Apply the filter rules from [§5.1](#51-orchestratorrequest-backend--worker) (old execution, terminal instance). Limit the batch size.
5. Build `newEvents = [OrchestratorStarted(now), ...messages]`. Keep the message IDs in the lease context (in memory, with the token as the key).
6. Resolve payload references to inline values. Exception: the worker sent `LARGE_PAYLOADS`, and the worker can resolve the reference ([§22.4](#224-two-layers-of-externalization)).
7. Send `WorkItem { orchestratorRequest, completionToken = lease.token }` to a worker stream that has a free orchestration slot and agrees with the filters. If the history is large and the worker supports streaming, set `requiresHistoryStreaming`. Keep the snapshot (the chunk list) with the token as the key.

If no worker stream is applicable (because of filters or full slots), do not get the lease. Leave the instance ready.

### 18.4 Complete an orchestration episode

Single-document atomicity is most important in this procedure.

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
        N-->>W: NOT_FOUND (stale delivery): backend delivers the work again
        Note over DB,FS: chunk + files are orphans → sweeper removes them
    end
```

Procedure:

1. **Validate the token.** Parse the token ([§20](#20-leases-and-completion-tokens)). Load the instance. Make sure that `lease.token == token`.
   - If they are not equal, the lease expired and a different node owns the instance. Return `NOT_FOUND`.
   - The token can also agree with a completion that **is already committed**. This occurs when the worker tries again after a lost response. In this case, return `OK` and do nothing. To find this case, compare `episode` and the last committed token. Keep this token on the instance as `lastCommittedToken`.
2. **Apply the actions** ([§5.3](#53-actions-and-their-effects)) in memory. The result is the new history events, the new instance fields, and the outbox entries. Give each outbox entry a **deterministic ID**: `o|{instanceId}|{executionId}|e{episode}|{index}`.
3. **Externalize** large values (event payloads, output, custom status) to the file system. No document refers to these files yet. Thus, a crash at this step leaves only orphans.
4. **`CREATE` the history chunk** for this episode. Add a random attempt suffix to its ID, so that concurrent or failed attempts cannot have the same ID. The chunk is not visible until the instance refers to it.
5. **Commit** with one `CAS(instance, v)`. This CAS does these changes:
   - It adds the chunk ID to `history.chunks` and updates `eventCount`.
   - It sets the status, output, failure, customStatus, `lastUpdatedAt`, `completedAt`, and `traceContext`.
   - It adds the processed message IDs to `inbox.consumedIds`. It uses `numEventsProcessed` to find the processed messages.
   - It adds the outbox entries.
   - It removes the lease and sets `lastCommittedToken = token`.
6. **If the instance document becomes large** (a large outbox, or many chunk IDs), compact it. Move the old chunk IDs into a "chunk index" document. Write this document before the commit, and refer to it from the instance. Decrease `consumedIds` to the dedupe window ([§21](#21-idempotency-and-deduplication)).
7. **Return `OK`.** After this step, the change stream controls all work, and all work is idempotent.

**Continue-as-new** uses the same pattern. In one CAS, set a new `executionId`, replace `history.chunks` with the first chunk of the new execution (from step 4), and put **only** the messages of the new execution in the outbox. The relay starts the next episode as usual. Thus, a loop in the process is not necessary.

**Rewind** is also one CAS. Write one chunk that contains `newHistory`. Set `history.chunks = [thatChunk]` and `status = RUNNING`. To restart the execution, add an `ExecutionRewound` for the instance to the outbox. Also add rewind messages for the failed children.

### 18.5 The outbox relay

For each change to an instance document with an `outbox` that is not empty, the relay does these steps:

1. For each entry, `CREATE` the target document. Derive its ID from the ID of the outbox entry:
   - `activity` → activity document `a|{instanceId}|{executionId}|{taskId}`
   - `timer` → message document for the instance itself, with `visibleAt = fireAt`
   - `message` (sub-orchestration start, `EventRaised`, completion to the parent, entity message, terminate) → message document for the target, with the ID `m|{target}|from:{outboxId}`

   If a `CREATE` fails because the document already exists, the step is a success. This rule makes the relay idempotent.
2. `CAS(instance, v)` to remove the relayed entries. If the CAS fails, read the document again and remove the entries that are still there. Only commits add entries, and only the relay removes entries. Thus, after some attempts, the result is always correct.
3. Delete the message documents in `consumedIds` that still exist. This is safe, because the instance has a record of the consumption.

The relay can run on any node. If the relay runs more than one time, there is no problem. The sequence across targets is not guaranteed, and the protocol does not require it. The `seq` field keeps the sequence for each target.

### 18.6 Activities

1. **Dispatch.** The activity dispatcher receives the change event for the new `activity` document. Or, it finds the document in a catch-up scan of `visibleAt <= now AND (lease == null OR lease.expiresAt < now)`. It gets the lease with `CAS` and sends an `activityRequest` with `completionToken = lease.token`.
2. **Complete.** Validate the token against the activity document. If the result is large, externalize it. `CREATE` the response message `m|{instanceId}|act:{executionId}:{taskId}`. This ID is deterministic, thus duplicates become one document. Then delete the activity document. The process can crash between these two steps. In this case, the activity runs again, and its second completion tries to create the same message ID. This has no effect.
3. **Abandon or lease expiry.** Use `CAS` to remove the lease and to move `visibleAt` forward by a backoff.

An activity can run for more time than the lease. Use one of these two solutions:

- Use a long lease for activities (minutes to hours).
- Renew the lease while the work item is outstanding on a live stream. Expire a lease only when the stream that holds it is closed.

### 18.7 Entities

The flow is the same as for orchestrations, but it uses the entity document:

- Dispatch gets the lease and builds `EntityRequest` from the queued operation messages. If the entity is locked, use only the messages from the lock holder.
- Completion uses one `CAS`. This CAS writes the new state and updates `consumedIds` for the processed operations. It also adds outbox entries: responses to callers, `sendSignal`, `startNewOrchestration`, and `EntityLockGranted`.
- Lock requests are also messages. The commit of the entity grants them or puts them in the lock queue. Thus, the lock state changes atomically with the entity.

## 19. How to use the change stream

The change stream replaces polling in all components:

| Consumer | Monitored changes | Reaction |
| --- | --- | --- |
| Outbox relay | `instance` and `entity` updates with an `outbox` that is not empty | [§18.5](#185-the-outbox-relay) |
| Orchestration and entity dispatchers | `message` inserts. `instance` and `entity` updates that remove a lease while messages stay in the inbox. | Add the instance to an in-memory ready set (for each owned partition). Dispatch the instance when a worker slot is free. |
| Activity dispatcher | `activity` inserts and lease releases | Add the activity to the in-memory ready queue. |
| Timer promoter | `message` inserts with `visibleAt > now` | Keep an in-memory min-heap of due times for each owned partition. When a time comes, mark the target as ready. At startup, build the heap again with a query. |
| Waiter hub | `instance` updates that change `status` | Complete the pending `WaitForInstanceStart` and `WaitForInstanceCompletion` calls on this node. To prevent missed events, register the waiter **before** you read the current status. The test host also does this. |
| Sweeper | Instance deletes | Schedule the cleanup of files and orphans. |

**Rules for robustness**

- **Use change events only as hints.** Read the document again before you do an action. Events can have duplicates and can come late. The database can also compact events.
- **Persist the cursors** (in the `cursor` document) *after* you process an event. Then the processing is at least once.
- **Run a catch-up scan at a low frequency** for each partition, for example each 30–60 seconds. Use indexed queries to find ready instances, due timers, and expired leases. This scan finds the work from missed events, cursor resets, and gaps in the change-stream retention.

## 20. Leases and completion tokens

The backend must use the completion token to find, in O(1), the document and the lease of a completion. It must also reject old tokens:

```text
token = base64url( kind | hub | docId | leaseNonce | episode/attempt )   // optionally HMAC-signed
```

- `kind` is orchestration, activity, or entity. `docId` identifies the instance, activity, or entity document. `leaseNonce` is a random value that the document stores in `lease.token`.
- Accept a completion only in these two conditions: the current `lease.token` of the document is equal to the token, or `lastCommittedToken` is equal to the token (an idempotent retry).
- Sign the token, or make it impossible to guess. Then a worker cannot complete the work of a different worker with a false token.
- **Lease duration.** Orchestrations usually complete quickly. Start with a duration of approximately 1–5 minutes. Use a similar duration for entities. Activities can run for an unknown time (refer to [§18.6](#186-activities)).
- **Renewal.** While the stream that received a work item stays connected, the dispatcher can renew the lease with `CAS` before the lease expires. When the stream disconnects, stop the renewal. The lease then expires, and the backend delivers the work again. This agrees with the behavior of the worker: until the backend leases the work again, the worker can complete work from a closed stream through a different connection.

## 21. Idempotency and deduplication

Duplicates come from three sources. Each source has a different defense:

| Source | Example | Defense |
| --- | --- | --- |
| Completion retries | The worker tries `CompleteOrchestratorTask` again after a timeout, but the first attempt already committed. | The `lastCommittedToken` check returns `OK`. |
| Relay re-runs | The relay crashes after it creates messages, but before it removes the entries from the outbox. | Deterministic target IDs and `CREATE`. A second create has no effect. |
| Re-creation after consumption | The relay runs again **after** the consumer processed and deleted the message. Thus, the `CREATE` is successful again. | (a) The `inbox.consumedIds` window of the consumer rejects the ID. (b) **Semantic dedupe against the history.** |

**Semantic dedupe** is the last defense, and it has no time window. Before you add a message to `newEvents`, examine the history. If the history makes the message unnecessary, discard the message. These are the applicable messages:

- `TaskCompleted` or `TaskFailed` with a `taskScheduledId` that already has a completion in the history, or that has no related `TaskScheduled`.
- `TimerFired` with a `timerId` that already fired.
- `SubOrchestrationInstanceCompleted` or `Failed` that the history already has for that `taskScheduledId`.
- `ExecutionStarted` for an `executionId` that already started.
- `EntityOperationCompleted`, `Failed`, or `EntityLockGranted` for a `requestId` or `criticalSectionId` that the history already has.

Semantic dedupe is not possible for `EventRaised`, or for terminate, suspend, and resume from a client. For these messages, the `consumedIds` window is the authority. Make the window larger than the longest possible relay retry. For example, keep the last *N* IDs, or the IDs of the last *T* hours. Clients insert their events directly, not through a relay. Thus, the relay does not create these events again.

Keep an index of the history events in the instance document, for example `completedTaskIds` and `firedTimerIds`. Then these checks do not have to read the history chunks.

## 22. Large payloads on the file system

### 22.1 Reason

Documents have a hard size limit, and the history can become very large. Inputs, outputs, activity results, event data, custom status, and entity state can each be some megabytes. If only small values are inline, all documents and all CAS operations stay small and fast.

### 22.2 Format and layout

- **Threshold:** Keep values of a maximum of *T* bytes inline (for example 16–64 KiB). Store larger values as files. Also use a size budget for each document. If a commit makes the instance document larger than its budget, externalize the largest fields first.
- **Reference format** (the document stores it in place of the value):

  ```jsonc
  { "ref": "fs:v1:orders/order-123/6f1c/01JB2Z...zst", "len": 3145728, "sha256": "...", "enc": "zstd" }
  ```

- **Directory layout:** `{root}/{hub}/{instanceId-hash-prefix}/{instanceId}/{executionId}/{ulid}.{enc}`. Each instance has its own directory. Thus, a purge is one recursive delete. The hash prefix prevents too many entries in one directory.
- **Immutability:** The backend writes a payload file one time and does not change it. For new data, it writes a new file with a new ULID.

### 22.3 Write and read protocol

1. **Write the file before the document that refers to it.** Write to `*.tmp`, do an `fsync`, and rename the file atomically to the final name. Then do an `fsync` on the directory. Only after these steps can the document CAS refer to the file. A crash can leave an unreferenced file. A crash cannot cause a reference to a missing file.
2. **Read:** Resolve references when you build work items and client responses. Do a check of `len`, and optionally of `sha256`. Keep recently used payloads in an in-memory cache, because history replay reads the same inputs again in each episode.
3. **Do not change a referenced file.** Retries write new files. The old files become orphans.
4. **Garbage collection** ([§23](#23-queries-purge-and-retention)) uses reachability. A file is live if a live document refers to it. Delete the files that no document refers to and that are older than a grace period (for example 24 hours). To make this scan fast, keep a manifest for each instance, or use the per-instance directory.

### 22.4 Two layers of externalization

Keep these two layers separate:

| Layer | Component that externalizes | What the backend receives | Notes |
| --- | --- | --- | --- |
| **SDK-level** ([src/Extensions/AzureBlobPayloads](../src/Extensions/AzureBlobPayloads)) | A gRPC interceptor in the client and in the worker. It uploads values that are larger than `ThresholdBytes` (default 256 KiB, maximum 1 MiB) to Azure Blob Storage. | Opaque strings, for example `blob:v2:https://...` | Store them as usual strings. Workers that send `WORKER_CAPABILITY_LARGE_PAYLOADS` resolve them. The backend must not interpret them. |
| **Backend-level** (this design, `fs:v1:`) | The backend, when it stores the values | `fs:v1:` references in its own documents | **Resolve them before you send data to a worker or to a client.** SDKs cannot read `fs:` tokens. |

You can also move the file system into the SDK layer. `PayloadStore` is a public abstract class ([PayloadStore.cs](../src/Extensions/AzureBlobPayloads/PayloadStore/PayloadStore.cs)) with `UploadAsync`, `DownloadAsync`, `DeleteAsync`, and `IsKnownPayloadToken`. The DI helpers register it with `TryAddSingleton`. Thus, if you register a custom store first, the SDK uses your store.

If the workers share a file-system `PayloadStore`, the backend can send `fs:` tokens directly to workers that send `LARGE_PAYLOADS`. Then large values do not go through the backend. Before you use this solution, examine how the extension validates `LargePayloadStorageOptions`. At this time, the validation expects Blob Storage settings. Start with backend-level resolution. Use the direct pass-through only as an optimization.

## 23. Queries, purge, and retention

### 23.1 Queries

- **Indexes:** `(hub, kind, status, createdAt)`, `(hub, kind, completedAt)`, `(hub, kind, instanceId)` for prefix queries, and `(hub, kind, lastModifiedAt)` for entities.
- **Continuation tokens:** Encode the sort key of the last returned item (for example `createdAt|instanceId`). Continue with a range query. Do not use offsets. Offsets give incorrect results when the backend inserts or purges instances between two pages.
- `fetchInputsAndOutputs = false` means: do not resolve payload references, and do not return those fields.

### 23.2 Purge

For each target instance (a single ID, a filter page, or a batch of a maximum of 500 IDs), do these steps:

1. Make sure that the instance is terminal. If it is not terminal, skip it. For a single-ID purge, return `FAILED_PRECONDITION`.
2. If `recursive` is set, add the children to the work list. Use the `SubOrchestrationInstanceCreated` events in the history index to find them.
3. Delete in this sequence: the history chunks, then the remaining message and activity documents, then **the instance document**. The instance document is the anchor. Keep it until the backend deletes all other documents. Then, after a crash during a purge, you can continue the purge.
4. Write a `payload-tombstone`, or use the per-instance directory. The sweeper deletes the files **after** the backend deletes the instance document.
5. For filter purges, obey `timeout`. If the time ends, stop and return `isComplete = false`.

### 23.3 Retention

An optional background job purges the terminal instances that are older than a configured age. It uses the same procedure.

## 24. Scale-out

- **Stateless nodes behind a load balancer.** Workers and clients can connect to any node. Client RPCs do not have to go to a specific node.
- **Partition ownership.** Use a hash of `instanceId` to put the instances into *P* partitions (for example 32–256). Each backend node claims partitions with `ownership` documents that have leases (CAS and expiry). A node reads the change stream and runs dispatch, timers, and catch-up scans **only for its own partitions**. This limits the memory. It also prevents a race between two nodes for the lease of the same instance. If two nodes own the same partition at the same time, the leases still keep the data correct.
- **Work routing.** A node can send a work item only to a worker stream that is connected **to that node**. A node can own ready work but have no applicable stream. In this case, the node can do one of these steps:
  - Give the partition to a node that has streams (rebalance by connected worker capacity).
  - Send the work item to a peer node that has a free slot (node-to-node RPC). The lease and the token stay valid, because they are in the database.

  The simplest start is one dispatcher node for each partition, and a rebalancer that does not select nodes without workers.
- **Backpressure.** Count the outstanding work items for each stream and each kind. Do not go above the `maxConcurrent*` limits of the worker. When all slots are full, leave the items ready. Do not lease them.
- **Hot instances.** A single busy orchestration is serial by design. The main risk is a large fan-in that causes contention on `CAS(instance)`. The inbox is a set of separate message documents. Thus, senders do not cause contention. Only the dispatcher writes the instance document, so CAS conflicts on it are rare. Most of these conflicts come from the relay when it removes outbox entries. For these conflicts, try the CAS again.

## 25. Failure scenarios

| Failure | Result |
| --- | --- |
| A worker crashes during an episode | Its stream stops. The node does not renew the lease, and the lease expires. A node leases the instance again with a new token and delivers the same inbox messages again. A late completion with the old token gets `NOT_FOUND`. |
| A backend node crashes after the history chunk write, but before the instance CAS | No document refers to the chunk, so it is an orphan. The lease expires, and the backend delivers the episode again. |
| The backend crashes after the instance CAS, but before it replies to the worker | The worker tries again. The `lastCommittedToken` check returns `OK`. The relay processes the outbox later, from the change stream or from the catch-up scan. |
| The relay crashes during a relay operation | The relay runs again. `CREATE` with deterministic IDs prevents duplicates. The history-based dedupe prevents duplicates after consumption. |
| A gap in the change stream, or a loss of the cursor | The catch-up scans find ready instances, due timers, expired leases, and outboxes that are not empty. |
| The file system is not available | Writes of large values fail before the document commit. Return `UNAVAILABLE`, and the worker tries the completion again. Reads fail during the construction of work items, so the dispatcher waits before it tries again. |
| Two nodes claim the same partition | Both nodes try to get the lease. The CAS makes sure that only one node is successful for each instance. |
| Clock skew between nodes | If possible, use the server time of the database for `visibleAt` and for lease expiry comparisons. If this is not possible, use a tolerance window. Do not use the local clock of a node for history timestamps on the work of a different node. |

## 26. Delivery plan and tests

**Phase 1: Core orchestration.** `Hello`, `GetWorkItems` (single node, many streams, health pings), `StartInstance`, `GetInstance`, `WaitFor*`, `RaiseEvent`, `Terminate`, `Suspend`/`Resume`, orchestration and activity work items, timers, sub-orchestrations, continue-as-new, `QueryInstances`, `PurgeInstances`, and `StreamInstanceHistory`. Inline payloads only.

**Phase 2: Robustness.** Lease expiry and renewal, abandon, dedupe, catch-up scans, file-system payloads and GC, `ListInstanceIds`, `RestartInstance`, recursive terminate and purge, and `SkipGracefulOrchestrationTerminations`.

**Phase 3: Entities (V2) and rewind.**

**Phase 4: Scale-out.** Partition ownership, rebalancing, and cross-node forwarding.

**Tests**

- **Conformance harness.** [test/Grpc.IntegrationTests/GrpcSidecarFixture.cs](../test/Grpc.IntegrationTests/GrpcSidecarFixture.cs) hosts a sidecar in the process and runs the real .NET client and worker against it. Replace `TaskHubGrpcServer` + `InMemoryOrchestrationService` with the gRPC service of your backend. Then run [OrchestrationPatterns.cs](../test/Grpc.IntegrationTests/OrchestrationPatterns.cs), [GrpcDurableTaskClientIntegrationTests.cs](../test/Grpc.IntegrationTests/GrpcDurableTaskClientIntegrationTests.cs), [LargePayloadTests.cs](../test/Grpc.IntegrationTests/LargePayloadTests.cs), and the other tests without changes. [test/InProcessTestHost.Tests](../test/InProcessTestHost.Tests) has more scenarios: continue-as-new, concurrent timers, external events, purge, and races between work-item completions.
- **Black-box reference.** If the proto does not make the behavior clear, compare your backend with the Durable Task Scheduler emulator. The DTS emulator tests in the repository ([DtsEmulatorFactAttribute.cs](../test/Grpc.IntegrationTests/DtsEmulatorFactAttribute.cs), [run-dts-emulator-tests.ps1](../test/Grpc.IntegrationTests/run-dts-emulator-tests.ps1)) show how to run it.
- **Fault injection.** Stop the worker or a backend node between each two steps of [§18.4](#184-complete-an-orchestration-episode). Discard change events, and run the relay two times. Then make sure that each orchestration completes exactly one time with the correct output. Also make sure that the history has no duplicate activity results.
- **Other SDKs.** The Java, Python, JavaScript, and Go SDKs use the same protocol. Run at least one sample that is not .NET. This test finds assumptions that are specific to .NET.
