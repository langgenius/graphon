from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from graphon.dsl import inspect
from graphon.dsl.entities import DslCredentials
from graphon.dsl.node_factory import SlimDslNodeFactory
from graphon.engine import Engine
from graphon.engine.command.protocol import CommandChannel
from graphon.engine_events.base import EngineEvent
from graphon.engine_events.graph import GraphRunPausedEvent
from graphon.engine_events.node import NodeRunPauseRequestedEvent
from graphon.entities.graph_config import NodeConfigDict
from graphon.enums import BuiltinNodeTypes, NodeExecutionType
from graphon.graph.graph import Graph
from graphon.nodes.base.node import Node
from graphon.nodes.human_input.entities import Completed, HITLCallback, HITLContext
from graphon.nodes.human_input.human_input_node import HumanInputNode
from graphon.runtime.init_params import InitParams
from graphon.runtime.runtime_state import RuntimeState
from graphon.variables.segments import StringSegment
from tests.helpers.graphs import edge_config, end_node, graph_dsl, start_node


def loop_dsl() -> str:
    return graph_dsl(
        nodes=[
            start_node(),
            {
                "id": "loop",
                "data": {
                    "type": "loop",
                    "title": "Three rounds",
                    "loop_count": 3,
                    "start_node_id": "loop-start",
                    "break_conditions": [],
                    "logical_operator": "and",
                    "loop_variables": [
                        {
                            "label": "seed",
                            "var_type": "string",
                            "value_type": "constant",
                            "value": "fixed",
                        },
                    ],
                },
            },
            {
                "id": "loop-start",
                "data": {"type": "loop-start", "loop_id": "loop"},
            },
            {
                "id": "human-input",
                "data": {
                    "type": "human-input",
                    "title": "Approve loop round",
                    "loop_id": "loop",
                },
            },
            end_node([
                {"variable": "rounds", "value_selector": ["loop", "loop_round"]},
                {"variable": "seed", "value_selector": ["loop", "seed"]},
            ]),
        ],
        edges=[
            edge_config("start", "loop", edge_id="start-to-loop"),
            edge_config(
                "loop-start",
                "human-input",
                edge_id="loop-start-to-human-input",
            ),
            edge_config("loop", "end", edge_id="loop-to-end"),
        ],
    )


def iteration_dsl() -> str:
    return graph_dsl(
        nodes=[
            start_node(),
            {
                "id": "iteration",
                "data": {
                    "type": "iteration",
                    "title": "For each item",
                    "iterator_selector": ["start", "items"],
                    "output_selector": ["human-input", "answer"],
                    "start_node_id": "iteration-start",
                    "is_parallel": True,
                    "parallel_nums": 2,
                    "error_handle_mode": "terminated",
                    "flatten_output": True,
                },
            },
            {
                "id": "iteration-start",
                "data": {"type": "iteration-start", "iteration_id": "iteration"},
            },
            {
                "id": "human-input",
                "data": {
                    "type": "human-input",
                    "title": "Approve iteration item",
                    "iteration_id": "iteration",
                },
            },
            end_node([
                {"variable": "items", "value_selector": ["iteration", "output"]},
            ]),
        ],
        edges=[
            edge_config("start", "iteration"),
            edge_config("iteration-start", "human-input"),
            edge_config("iteration", "end"),
        ],
    )


@dataclass(frozen=True, slots=True)
class HumanInputNodeFactory:
    base_factory: SlimDslNodeFactory
    callback: HITLCallback

    def with_graph_config(
        self,
        graph_config: Mapping[str, Any],
    ) -> HumanInputNodeFactory:
        """Copy the wrapper while preserving the base factory's graph scope."""
        return HumanInputNodeFactory(
            base_factory=self.base_factory.with_graph_config(graph_config),
            callback=self.callback,
        )

    def validate_node(self, node_config: NodeConfigDict) -> NodeExecutionType:
        """Validate built-ins and the wrapper's custom Human Input node."""
        if node_config["data"].type == BuiltinNodeTypes.HUMAN_INPUT:
            HumanInputNode.validate_node_data(node_config["data"])
            return HumanInputNode.execution_type
        return self.base_factory.validate_node(node_config)

    def with_runtime_state(
        self,
        runtime_state: RuntimeState,
    ) -> HumanInputNodeFactory:
        return HumanInputNodeFactory(
            base_factory=self.base_factory.with_runtime_state(runtime_state),
            callback=self.callback,
        )

    def create_node(self, node_config: NodeConfigDict) -> Node:
        if node_config["data"].type != BuiltinNodeTypes.HUMAN_INPUT:
            return self.base_factory.create_node(node_config)
        return HumanInputNode(
            node_id=node_config["id"],
            data=HumanInputNode.validate_node_data(node_config["data"]),
            init_params=self.base_factory.init_params,
            runtime_state=self.base_factory.runtime_state,
            hitl_callback=self.callback,
        )


def hitl_engine(
    dsl: str,
    *,
    runtime_state: RuntimeState,
    callback: HITLCallback,
    command_channel: CommandChannel | None = None,
) -> Engine:
    plan = inspect(dsl)
    graph_config = plan.document.graph_config
    if graph_config is None:
        msg = "test DSL must contain a graph"
        raise AssertionError(msg)
    init_params = InitParams(
        workflow_id="workflow",
        graph_config=graph_config,
        run_context={"workflow_execution_id": "workflow-execution"},
        call_depth=0,
    )
    base_factory = SlimDslNodeFactory(
        graph_config=graph_config,
        init_params=init_params,
        runtime_state=runtime_state,
        credentials=DslCredentials(),
        dependencies=list(plan.dependencies),
    )
    graph = Graph.init(
        graph_config=graph_config,
        node_factory=HumanInputNodeFactory(
            base_factory=base_factory,
            callback=callback,
        ),
        root_node_id="start",
    )
    return Engine(
        graph=graph,
        runtime_state=runtime_state,
        command_channel=command_channel,
        workers=2,
    )


def snapshot_after_hitl_pause(
    engine: Engine,
) -> tuple[str, list[EngineEvent]]:
    events = list(engine.run())
    assert any(isinstance(event, NodeRunPauseRequestedEvent) for event in events)
    assert any(isinstance(event, GraphRunPausedEvent) for event in events)
    return engine.runtime_state.dumps(), events


def completed_hitl(answer: str) -> Completed:
    return Completed(
        selected_handle="source",
        inputs={},
        outputs={"answer": StringSegment(value=answer)},
    )


def complete_loop_hitl(context: HITLContext) -> Completed:
    _ = context
    return completed_hitl("approved")


def complete_iteration_hitl(context: HITLContext) -> Completed:
    item = context.variable_pool.get(("iteration", "item"))
    assert item is not None
    return completed_hitl(f"{item.text}!")
