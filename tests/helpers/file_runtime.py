from __future__ import annotations

from unittest.mock import MagicMock

from graphon.engine import Engine
from graphon.file import File, FileTransferMethod, FileType
from graphon.file.protocols import WorkflowFileRuntimeProtocol
from graphon.graph.graph import Graph
from graphon.nodes.base.entities import OutputVariableEntity
from graphon.nodes.document_extractor.entities import DocumentExtractorNodeData
from graphon.nodes.document_extractor.node import DocumentExtractorNode
from graphon.nodes.end.end_node import EndNode
from graphon.nodes.end.entities import EndNodeData
from graphon.nodes.start.entities import StartNodeData
from graphon.nodes.start.start_node import StartNode
from graphon.runtime.init_params import InitParams
from tests.helpers.builders import build_runtime_state


def make_file_adapter(name: str, *, send_format: str = "url") -> MagicMock:
    return MagicMock(
        multimodal_send_format=send_format,
        resolve_file_url=MagicMock(return_value=f"https://{name}.example/report.txt"),
        load_file_bytes=MagicMock(return_value=f"Document from {name}".encode()),
    )


def make_file() -> File:
    return File(
        file_type=FileType.DOCUMENT,
        transfer_method=FileTransferMethod.LOCAL_FILE,
        reference="shared-upload",
        filename="report.txt",
        extension=".txt",
        mime_type="text/plain",
    )


def make_file_engine(
    file: File, *, file_runtime: WorkflowFileRuntimeProtocol | None = None
) -> Engine:
    state = build_runtime_state({"file": file})
    params = InitParams(
        workflow_id="workflow", graph_config={}, run_context={}, call_depth=0
    )
    graph = (
        Graph
        .new()
        .add_root(
            StartNode("start", StartNodeData(), init_params=params, runtime_state=state)
        )
        .add_node(
            DocumentExtractorNode(
                "extract",
                DocumentExtractorNodeData(variable_selector=["sys", "file"]),
                init_params=params,
                runtime_state=state,
            )
        )
        .add_node(
            EndNode(
                "end",
                EndNodeData(
                    outputs=[
                        OutputVariableEntity(
                            variable="text", value_selector=["extract", "text"]
                        ),
                        OutputVariableEntity(
                            variable="url", value_selector=["sys", "file", "url"]
                        ),
                    ]
                ),
                init_params=params,
                runtime_state=state,
            )
        )
        .build()
    )
    return Engine(graph, state, workers=1, file_runtime=file_runtime)
