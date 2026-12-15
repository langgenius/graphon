from __future__ import annotations

from typing import Any

from tests.helpers.graphs import graph_dsl, start_node

OPENAI_PLUGIN_ID = "langgenius/openai:0.3.8@test"


def openai_credentials() -> dict[str, Any]:
    return {
        "model_credentials": [
            {
                "vendor": "openai",
                "values": {"api_key": "secret-key"},
            },
        ],
    }


def openai_dependency() -> dict[str, Any]:
    return {
        "type": "marketplace",
        "value": {"marketplace_plugin_unique_identifier": OPENAI_PLUGIN_ID},
    }


def graph_dsl_for_node(node_data: dict[str, Any]) -> str:
    return graph_dsl_for_nodes(
        nodes=[{"id": "node", "data": node_data}],
        edges=[{"source": "start", "target": "node"}],
    )


def graph_dsl_for_nodes(
    *,
    nodes: list[dict[str, Any]],
    edges: list[dict[str, Any]],
) -> str:
    return graph_dsl(
        nodes=[start_node(), *nodes],
        edges=edges,
        dependencies=[openai_dependency()],
    )


def http_request_data() -> dict[str, Any]:
    return {
        "type": "http-request",
        "method": "get",
        "url": "https://example.com/api",
        "authorization": {"type": "no-auth"},
        "headers": "",
        "params": "",
        "body": {"type": "none"},
    }


def variable_aggregator_data() -> dict[str, Any]:
    return {
        "type": "variable-aggregator",
        "output_type": "string",
        "variables": [["missing", "value"], ["start", "candidate"]],
    }


def assigner_v2_data() -> dict[str, Any]:
    return {
        "type": "assigner",
        "version": "2",
        "items": [
            {
                "variable_selector": ["conversation", "topic"],
                "input_type": "variable",
                "operation": "over-write",
                "value": ["start", "value"],
            },
        ],
    }


def list_operator_data() -> dict[str, Any]:
    return {
        "type": "list-operator",
        "variable": ["start", "items"],
        "filter_by": {"enabled": False, "conditions": []},
        "order_by": {"enabled": False},
        "limit": {"enabled": False},
    }


def model_config(name: str) -> dict[str, Any]:
    return {
        "provider": "langgenius/openai/openai",
        "name": name,
        "mode": "chat",
        "completion_params": {"temperature": 0.1},
    }


def question_classifier_data() -> dict[str, Any]:
    return {
        "type": "question-classifier",
        "query_variable_selector": ["start", "query"],
        "model": model_config("classifier-model"),
        "classes": [
            {"id": "billing", "name": "Billing questions", "label": "Billing"},
            {"id": "refund", "name": "Refund requests", "label": "Refunds"},
        ],
        "instruction": "Choose the best category.",
    }


def parameter_extractor_data() -> dict[str, Any]:
    return {
        "type": "parameter-extractor",
        "query": ["start", "query"],
        "model": model_config("extractor-model"),
        "parameters": [
            {
                "name": "location",
                "type": "string",
                "description": "The requested location",
                "required": True,
            },
        ],
        "instruction": "Extract the requested location.",
        "reasoning_mode": "prompt",
    }
