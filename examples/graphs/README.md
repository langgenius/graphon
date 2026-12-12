<!-- knowledge
last_checked: "2026-12-12T20:09:38Z"
-->
# Graph Language scenarios

The [five workflows](https://github.com/langgenius/graphon/tree/c7e8feae5829f83a93fa8b32a3e63643a7924e74/examples/graphs) use the flat `kind: graph` format.
To inspect their structure without starting an Engine, run this example
from the root of the [matching importer revision](https://github.com/langgenius/graphon/tree/c7e8feae5829f83a93fa8b32a3e63643a7924e74).

```python
from pathlib import Path
from graphon.dsl import import_definition

path = Path("examples/graphs/graph_call.yml")
definition = import_definition(path.read_text(encoding="utf-8"), graph_id=path.name)
print(definition.root.entry_node_id)
print(definition.root.nodes["compose"].body.nodes["greet"].graph_ref)
```

[Acceptance cases](https://github.com/langgenius/graphon/blob/c7e8feae5829f83a93fa8b32a3e63643a7924e74/examples/graphs/cases.json) record inputs and expected outputs for each file.
The [import tests](https://github.com/langgenius/graphon/blob/c7e8feae5829f83a93fa8b32a3e63643a7924e74/tests/dsl/test_graph_definition.py) check all five
definitions and exercise the first three scenarios through `loads()`.
Graph Call execution and event-driven human input remain runtime requirements.
The human input case describes expected requests and responses. A host matches
each live request ID before submitting its response.

## Executable scenarios

[Sequence](https://github.com/langgenius/graphon/blob/c7e8feae5829f83a93fa8b32a3e63643a7924e74/examples/graphs/sequence.yml) turns a name into a greeting.
[IF-ELSE](https://github.com/langgenius/graphon/blob/c7e8feae5829f83a93fa8b32a3e63643a7924e74/examples/graphs/if_else.yml) routes high-priority requests to the expedited queue.
[Containers](https://github.com/langgenius/graphon/blob/c7e8feae5829f83a93fa8b32a3e63643a7924e74/examples/graphs/containers.yml) takes `batch.items`, runs a separate Loop for each
item in a parallel Iteration and returns labels in input order.

## Graph Call

[Graph Call](https://github.com/langgenius/graphon/blob/c7e8feae5829f83a93fa8b32a3e63643a7924e74/examples/graphs/graph_call.yml) calls an inline body that invokes
[Sequence](https://github.com/langgenius/graphon/blob/c7e8feae5829f83a93fa8b32a3e63643a7924e74/examples/graphs/sequence.yml) by reference. Each call selects one target.
`start_node_id` identifies the entry of a body nested under the calling node.
`graph_ref` names a graph relative to the document containing the reference.
Import keeps the reference intact. Resolving the target belongs to execution.

With `recipient` set to `Ada`, each call binds `name` in its own frame.
Sequence returns `greeting`. The inline body exposes it as `message`, so the
root receives `Hello, Ada!` without reading either child's local variables.

[Graph references](https://github.com/langgenius/graphon/blob/c7e8feae5829f83a93fa8b32a3e63643a7924e74/src/graphon/graph/README.md#graph-reference) · [Call lifecycle](../../src/graphon/nodes/README.md#graph-call)

## Human in the loop

[Meeting details](https://github.com/langgenius/graphon/blob/c7e8feae5829f83a93fa8b32a3e63643a7924e74/examples/graphs/human_input.yml)

> **User story** · As a meeting organizer, I want to confirm the time while I wait for a room so that the schedule can be prepared immediately.

```mermaid
sequenceDiagram
    accTitle: The meeting nodes declare their own variables when they need confirmation
    accDescr: The YAML supplies proposals. In this scenario two running nodes request confirmation before rendering. Each answer fills a new variable in the original frame. The subject needs no confirmation.
    participant E as Engine
    participant R as Graph Execution
    actor H as Caller
    Note over E,H: Start with Room 1, 09:00 and Planning. The YAML alone renders<br/>the proposals. In this scenario Location and Schedule each emit<br/>InputRequired before rendering. On resume each node binds its<br/>template argument to the confirmed value in its own namespace.
    par Location declares place
        E->>R: Open A and declare [location, place]
        E-)H: Ask for the place
    and Schedule declares time
        E->>R: Open B and declare [schedule, time]
        E-)H: Ask for the time
    and Subject finishes
        E->>R: Commit What: Planning
    end
    E-->>H: run() returns Waiting
    H->>R: submitInput(B, {time: "10:00"})
    H->>E: Engine(graph, execution).run()
    E->>E: Schedule reads [schedule, time] and renders When: 10:00
    E-->>H: run() returns Waiting with A open
    H->>R: submitInput(A, {place: "Room 4"})
    H->>E: Engine(graph, execution).run()
    E->>E: Location reads [location, place] and renders Where: Room 4
    E-->>H: Output publishes where, when and what
    Note over E,H: The original [start, place] and [start, time] stay unchanged.<br/>The target importer maps the legacy end node to Output.
```

[Output](../../src/graphon/nodes/README.md#output) · [Input variables](../../src/graphon/variables/README.md#input-variables) · [Human input events](../../src/graphon/engine_events/README.md#human-input-events) · [Parallel input requests](../../src/graphon/engine/README.md#parallel-input-requests) · [Resuming an execution](../../src/graphon/runtime/README.md#resuming-an-interrupted-graph-execution)
