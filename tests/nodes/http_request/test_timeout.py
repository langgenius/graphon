from __future__ import annotations

import time
from http import HTTPStatus
from unittest.mock import MagicMock

import httpx
import pytest
from pytest_mock import MockerFixture

from graphon.enums import WorkflowNodeExecutionStatus
from graphon.http import HttpClientProtocol, HttpResponse
from graphon.nodes.http_request import (
    HttpRequestNode,
    HttpRequestNodeConfig,
    HttpRequestNodeData,
    HttpRequestNodeDependencies,
    build_http_request_config,
)
from graphon.nodes.http_request.entities import (
    HttpRequestNodeAuthorization,
    HttpRequestNodeBody,
    HttpRequestNodeTimeout,
)
from graphon.nodes.http_request.executor import Executor
from graphon.runtime.runtime_state import RuntimeState
from tests.helpers import build_init_params, build_variable_pool


def _build_http_client_mock() -> MagicMock:
    client = MagicMock(spec=HttpClientProtocol)
    client.max_retries_exceeded_error = RuntimeError
    client.request_error = RuntimeError
    client.get.return_value = HttpResponse(
        status_code=HTTPStatus.OK,
        headers={"Content-Type": "text/plain"},
        content=b"ok",
        url="https://example.com",
    )
    return client


def _build_node_data(
    *,
    timeout: HttpRequestNodeTimeout | None = None,
) -> HttpRequestNodeData:
    return HttpRequestNodeData(
        title="HTTP Request",
        method="get",
        url="https://example.com",
        authorization=HttpRequestNodeAuthorization(type="no-auth"),
        headers="",
        params="",
        body=HttpRequestNodeBody(type="none", data=[]),
        timeout=timeout,
    )


def _build_node(
    *,
    timeout: HttpRequestNodeTimeout | None = None,
    http_request_config: HttpRequestNodeConfig | None = None,
    http_client: HttpClientProtocol | None = None,
) -> HttpRequestNode:
    return HttpRequestNode(
        node_id="http",
        data=_build_node_data(timeout=timeout),
        init_params=build_init_params(graph_config={"nodes": [], "edges": []}),
        runtime_state=RuntimeState(
            workflow_id="workflow",
            variable_pool=build_variable_pool(),
            start_at=time.perf_counter(),
        ),
        http_request_config=http_request_config or build_http_request_config(),
        dependencies=HttpRequestNodeDependencies(
            tool_file_manager_factory=MagicMock(),
            file_manager=MagicMock(),
            file_reference_factory=MagicMock(),
            http_client=http_client,
        ),
    )


def test_http_request_node_uses_default_connect_timeout_for_pool() -> None:
    client = _build_http_client_mock()
    config = build_http_request_config(
        max_connect_timeout=10,
        max_read_timeout=600,
        max_write_timeout=600,
    )
    node = _build_node(http_request_config=config, http_client=client)

    result = node._run()

    assert result.status == WorkflowNodeExecutionStatus.SUCCEEDED
    client.get.assert_called_once()
    passed_timeout = client.get.call_args.kwargs["timeout"]
    assert passed_timeout == (10, 600, 600, 10)
    httpx_timeout = httpx.Timeout(passed_timeout)
    assert httpx_timeout.connect == 10
    assert httpx_timeout.read == 600
    assert httpx_timeout.write == 600
    assert httpx_timeout.pool == 10


def test_http_request_node_uses_custom_connect_timeout_for_pool() -> None:
    client = _build_http_client_mock()
    node = _build_node(
        timeout=HttpRequestNodeTimeout(connect=5, read=30, write=15),
        http_client=client,
    )

    result = node._run()

    assert result.status == WorkflowNodeExecutionStatus.SUCCEEDED
    client.get.assert_called_once()
    passed_timeout = client.get.call_args.kwargs["timeout"]
    assert passed_timeout == (5, 30, 15, 5)
    httpx_timeout = httpx.Timeout(passed_timeout)
    assert httpx_timeout.connect == 5
    assert httpx_timeout.read == 30
    assert httpx_timeout.write == 15
    assert httpx_timeout.pool == 5


def test_http_request_node_resolves_partial_timeout_with_configured_defaults() -> None:
    client = _build_http_client_mock()
    config = build_http_request_config(
        max_connect_timeout=12,
        max_read_timeout=300,
        max_write_timeout=450,
    )
    node = _build_node(
        timeout=HttpRequestNodeTimeout(read=30),
        http_request_config=config,
        http_client=client,
    )

    result = node._run()

    assert result.status == WorkflowNodeExecutionStatus.SUCCEEDED
    client.get.assert_called_once()
    passed_timeout = client.get.call_args.kwargs["timeout"]
    assert passed_timeout == (12, 30, 450, 12)
    httpx_timeout = httpx.Timeout(passed_timeout)
    assert httpx_timeout.connect == 12
    assert httpx_timeout.read == 30
    assert httpx_timeout.write == 450
    assert httpx_timeout.pool == 12


@pytest.mark.parametrize(
    ("timeout", "max_connect_timeout", "expected_timeout"),
    [
        (
            HttpRequestNodeTimeout(connect=None, read=30, write=None),
            12,
            (None, 30, None, 12),
        ),
        (
            HttpRequestNodeTimeout(),
            15,
            (None, None, None, 15),
        ),
        (
            HttpRequestNodeTimeout(connect=7, read=None, write=20),
            12,
            (7, None, 20, 7),
        ),
        (
            HttpRequestNodeTimeout(connect=0, read=30, write=30),
            12,
            (0, 30, 30, 0),
        ),
    ],
)
def test_executor_passes_bounded_pool_timeout_for_partial_and_zero_timeouts(
    timeout: HttpRequestNodeTimeout,
    max_connect_timeout: int,
    expected_timeout: tuple[int | None, int | None, int | None, int],
) -> None:
    client = _build_http_client_mock()
    executor = Executor(
        node_data=_build_node_data(),
        timeout=timeout,
        variable_pool=build_variable_pool(),
        http_request_config=build_http_request_config(
            max_connect_timeout=max_connect_timeout,
        ),
        http_client=client,
        file_manager=MagicMock(),
    )

    response = executor.invoke()

    assert response.status_code == HTTPStatus.OK
    client.get.assert_called_once()
    passed_timeout = client.get.call_args.kwargs["timeout"]
    assert passed_timeout == expected_timeout
    httpx_timeout = httpx.Timeout(passed_timeout)
    assert httpx_timeout.pool is not None
    assert httpx_timeout.pool == expected_timeout[3]


def test_http_request_node_with_default_httpx_client_forwards_pool_timeout(
    mocker: MockerFixture,
) -> None:
    request = httpx.Request("GET", "https://example.com")
    response = httpx.Response(HTTPStatus.OK, request=request, content=b"ok")
    request_mock = mocker.patch(
        "graphon.http.client.httpx.request",
        return_value=response,
    )
    node = _build_node(
        timeout=HttpRequestNodeTimeout(connect=4, read=25, write=15),
    )

    result = node._run()

    assert result.status == WorkflowNodeExecutionStatus.SUCCEEDED
    request_mock.assert_called_once()
    _, _, kwargs = request_mock.mock_calls[0]
    assert isinstance(kwargs["timeout"], httpx.Timeout)
    assert kwargs["timeout"].connect == 4
    assert kwargs["timeout"].read == 25
    assert kwargs["timeout"].write == 15
    assert kwargs["timeout"].pool == 4
