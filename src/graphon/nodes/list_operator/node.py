import operator
from collections.abc import Callable, Sequence
from typing import Any, override

from graphon.enums import BuiltinNodeTypes, WorkflowNodeExecutionStatus
from graphon.file.models import File
from graphon.node_events.base import NodeRunResult
from graphon.nodes.base.node import Node
from graphon.variables.segments import (
    ArrayAnySegment,
    ArrayBooleanSegment,
    ArrayFileSegment,
    ArrayNumberSegment,
    ArraySegment,
    ArrayStringSegment,
)
from graphon.variables.template_resolution import convert_template

from .entities import FilterOperator, ListOperatorNodeData, Order
from .exc import (
    InvalidConditionError,
    InvalidFilterValueError,
    InvalidKeyError,
    ListOperatorError,
)

SupportedArray = (
    ArrayFileSegment | ArrayNumberSegment | ArrayStringSegment | ArrayBooleanSegment
)

_FILE_STRING_EXTRACTORS: dict[str, Callable[[File], str]] = {
    "name": lambda file: file.filename or "",
    "type": lambda file: str(file.type),
    "extension": lambda file: file.extension or "",
    "mime_type": lambda file: file.mime_type or "",
    "transfer_method": lambda file: str(file.transfer_method),
    "url": lambda file: file.remote_url or "",
    "related_id": lambda file: file.related_id or "",
}


class ListOperatorNode(Node[ListOperatorNodeData]):
    node_type = BuiltinNodeTypes.LIST_OPERATOR

    @classmethod
    @override
    def version(cls) -> str:
        return "1"

    @override
    def _run(self) -> NodeRunResult:
        variable = self.runtime_state.variable_pool.get(self.node_data.variable)
        if variable is None:
            return self._failed_result(
                f"Variable not found for selector: {self.node_data.variable}",
            )
        if not variable.value:
            return self._empty_result(variable)
        if not isinstance(variable, SupportedArray):
            return self._failed_result(
                f"Variable {self.node_data.variable} is not an array type, "
                f"actual type: {type(variable)}"
            )

        inputs, process_data = self._build_input_payloads(variable)

        try:
            variable = self._apply_operations(variable)
            outputs = self._build_outputs(variable)
            return NodeRunResult(
                status=WorkflowNodeExecutionStatus.SUCCEEDED,
                inputs=inputs,
                process_data=process_data,
                outputs=outputs,
            )
        except ListOperatorError as e:
            return NodeRunResult(
                status=WorkflowNodeExecutionStatus.FAILED,
                error=str(e),
                inputs=inputs,
                process_data=process_data,
                outputs={},
            )

    def _failed_result(self, error_message: str) -> NodeRunResult:
        return NodeRunResult(
            status=WorkflowNodeExecutionStatus.FAILED,
            error=error_message,
            inputs={},
            outputs={},
        )

    def _empty_result(self, variable: ArraySegment | Any) -> NodeRunResult:
        result = (
            variable.model_copy(update={"value": []})
            if isinstance(variable, ArraySegment)
            else ArrayAnySegment(value=[])
        )
        inputs = {"variable": []}
        process_data = {"variable": []}
        return NodeRunResult(
            status=WorkflowNodeExecutionStatus.SUCCEEDED,
            inputs=inputs,
            process_data=process_data,
            outputs=self._build_outputs(result),
        )

    def _build_input_payloads(
        self,
        variable: SupportedArray,
    ) -> tuple[dict[str, Sequence[object]], dict[str, Sequence[object]]]:
        if isinstance(variable, ArrayFileSegment):
            return (
                {"variable": [item.to_dict() for item in variable.value]},
                {"variable": [item.to_dict() for item in variable.value]},
            )
        return {"variable": variable.value}, {"variable": variable.value}

    def _apply_operations(
        self,
        variable: SupportedArray,
    ) -> SupportedArray:
        operations = (
            (self.node_data.filter_by.enabled, self._apply_filter),
            (self.node_data.extract_by.enabled, self._extract_slice),
            (self.node_data.order_by.enabled, self._apply_order),
            (self.node_data.limit.enabled, self._apply_slice),
        )
        for enabled, operation in operations:
            if enabled:
                variable = operation(variable)
        return variable

    @staticmethod
    def _build_outputs(variable: ArraySegment) -> dict[str, Any]:
        return {
            "result": variable,
            "first_record": variable.value[0] if variable.value else None,
            "last_record": variable.value[-1] if variable.value else None,
        }

    def _apply_filter(self, variable: SupportedArray) -> SupportedArray:
        for condition in self.node_data.filter_by.conditions:
            if isinstance(variable, ArrayStringSegment):
                if not isinstance(condition.value, str):
                    msg = f"Invalid filter value: {condition.value}"
                    raise InvalidFilterValueError(msg)
                value = convert_template(
                    self.runtime_state.variable_pool,
                    condition.value,
                ).text
                predicate = _string_filter(
                    condition=condition.comparison_operator,
                    value=value,
                )
                result = list(filter(predicate, variable.value))
            elif isinstance(variable, ArrayNumberSegment):
                if not isinstance(condition.value, str):
                    msg = f"Invalid filter value: {condition.value}"
                    raise InvalidFilterValueError(msg)
                value = convert_template(
                    self.runtime_state.variable_pool,
                    condition.value,
                ).text
                predicate = _number_filter(
                    condition=condition.comparison_operator,
                    value=float(value),
                )
                result = list(filter(predicate, variable.value))
            elif isinstance(variable, ArrayFileSegment):
                if isinstance(condition.value, str):
                    value = convert_template(
                        self.runtime_state.variable_pool,
                        condition.value,
                    ).text
                elif isinstance(condition.value, bool):
                    msg = (
                        "File filter expects a string value, "
                        f"got {type(condition.value)}"
                    )
                    raise TypeError(msg)
                else:
                    value = condition.value
                predicate = _file_filter(
                    key=condition.key,
                    condition=condition.comparison_operator,
                    value=value,
                )
                result = list(filter(predicate, variable.value))
            else:
                if not isinstance(condition.value, bool):
                    msg = (
                        "Boolean filter expects a boolean value, "
                        f"got {type(condition.value)}"
                    )
                    raise TypeError(msg)
                predicate = _boolean_filter(
                    condition=condition.comparison_operator,
                    value=condition.value,
                )
                result = list(filter(predicate, variable.value))
            variable = variable.model_copy(update={"value": result})
        return variable

    def _apply_order(self, variable: SupportedArray) -> SupportedArray:
        if isinstance(
            variable,
            (ArrayStringSegment, ArrayNumberSegment, ArrayBooleanSegment),
        ):
            result = sorted(
                variable.value,
                reverse=self.node_data.order_by.value == Order.DESC,
            )
            variable = variable.model_copy(update={"value": result})
        else:
            result = _sort_files(
                order=self.node_data.order_by.value,
                order_by=self.node_data.order_by.key,
                array=variable.value,
            )
            variable = variable.model_copy(update={"value": result})

        return variable

    def _apply_slice(self, variable: SupportedArray) -> SupportedArray:
        if self.node_data.limit.size < 0:
            return variable
        result = variable.value[: self.node_data.limit.size]
        return variable.model_copy(update={"value": result})

    def _extract_slice(
        self,
        variable: SupportedArray,
    ) -> SupportedArray:
        value = int(
            convert_template(
                self.runtime_state.variable_pool,
                self.node_data.extract_by.serial,
            ).text,
        )
        if value < 1:
            msg = f"Invalid serial index: must be >= 1, got {value}"
            raise ValueError(msg)
        if value > len(variable.value):
            msg = f"Invalid serial index: must be <= {len(variable.value)}, got {value}"
            raise InvalidKeyError(msg)
        value -= 1
        result = variable.value[value]
        return variable.model_copy(update={"value": [result]})


def _string_filter(*, condition: str, value: str) -> Callable[[str], bool]:
    filters: dict[str, Callable[[str], bool]] = {
        "empty": operator.not_,
        "not empty": bool,
        "contains": lambda item: value in item,
        "not contains": lambda item: value not in item,
        "start with": lambda item: item.startswith(value),
        "end with": lambda item: item.endswith(value),
        "is": lambda item: item == value,
        "is not": lambda item: item != value,
        "in": lambda item: item in value,
        "not in": lambda item: item not in value,
    }
    predicate = filters.get(condition)
    if predicate is None:
        msg = f"Invalid condition: {condition}"
        raise InvalidConditionError(msg)
    return predicate


def _sequence_filter(
    *,
    condition: str,
    value: Sequence[str],
) -> Callable[[str], bool]:
    match condition:
        case "in":
            return lambda item: item in value
        case "not in":
            return lambda item: item not in value
        case _:
            msg = f"Invalid condition: {condition}"
            raise InvalidConditionError(msg)


def _number_filter(
    *,
    condition: str,
    value: float,
) -> Callable[[int | float], bool]:
    match condition:
        case "=":
            return lambda item: item == value
        case "≠":
            return lambda item: item != value
        case "<":
            return lambda item: item < value
        case "≤":
            return lambda item: item <= value
        case ">":
            return lambda item: item > value
        case "≥":
            return lambda item: item >= value
        case _:
            msg = f"Invalid condition: {condition}"
            raise InvalidConditionError(msg)


def _boolean_filter(
    *,
    condition: FilterOperator,
    value: bool,
) -> Callable[[bool], bool]:
    match condition:
        case FilterOperator.IS:
            return lambda item: item == value
        case FilterOperator.IS_NOT:
            return lambda item: item != value
        case _:
            msg = f"Invalid condition: {condition}"
            raise InvalidConditionError(msg)


def _file_filter(
    *,
    key: str,
    condition: str,
    value: str | Sequence[str],
) -> Callable[[File], bool]:
    if key == "size" and isinstance(value, str):
        return lambda file: _number_filter(condition=condition, value=float(value))(
            file.size
        )
    extract = _FILE_STRING_EXTRACTORS.get(key)
    if extract is not None:
        if key in {"type", "transfer_method"}:
            return lambda file: _sequence_filter(condition=condition, value=value)(
                extract(file)
            )
        if isinstance(value, str):
            return lambda file: _string_filter(condition=condition, value=value)(
                extract(file)
            )
    msg = f"Invalid key: {key}"
    raise InvalidKeyError(msg)


def _sort_files(
    *,
    order: Order,
    order_by: str = "",
    array: Sequence[File],
) -> list[File]:
    if order_by == "size":
        return sorted(array, key=lambda file: file.size, reverse=order == Order.DESC)
    if extract := _FILE_STRING_EXTRACTORS.get(order_by):
        return sorted(array, key=extract, reverse=order == Order.DESC)
    msg = f"Invalid order key: {order_by}"
    raise InvalidKeyError(msg)
