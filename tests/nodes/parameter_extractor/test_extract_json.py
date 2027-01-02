import json

import pytest

from graphon.nodes.parameter_extractor.parameter_extractor_node import (
    ParameterExtractorNode,
    extract_json,
)


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        # Plain JSON objects and arrays
        ('{"a": 1, "b": "ok"}', '{"a": 1, "b": "ok"}'),
        ('[1, 2, {"c": true}]', '[1, 2, {"c": true}]'),
        # Braces and brackets inside string values
        ('{"msg": "hello } world"}', '{"msg": "hello } world"}'),
        ('{"msg": "hello { world"}', '{"msg": "hello { world"}'),
        ('{"a": "arr [1, 2", "b": 3}', '{"a": "arr [1, 2", "b": 3}'),
        ('{"a": "arr ] end", "b": 3}', '{"a": "arr ] end", "b": 3}'),
        # Escaped quotation marks
        ('{"msg": "a \\" } \\" b"}', '{"msg": "a \\" } \\" b"}'),
        ('{"msg": "quoted \\"{x}\\" end"}', '{"msg": "quoted \\"{x}\\" end"}'),
        # Escaped backslash right before closing quote
        ('{"k": "a\\\\"}', '{"k": "a\\\\"}'),
        ('{"path": "C:\\\\dir\\\\", "x": 1}', '{"path": "C:\\\\dir\\\\", "x": 1}'),
        # Escaped backslash followed by escaped quote inside string
        ('{"k": "a\\\\\\"}b", "ok": true}', '{"k": "a\\\\\\"}b", "ok": true}'),
        # Nested arrays and objects with delimiters in strings and trailing prose
        (
            '{"nested": {"arr": [{"k": "v}"}, {"m": "a[b]c"}]}, "ok": true} trailing text',
            '{"nested": {"arr": [{"k": "v}"}, {"m": "a[b]c"}]}, "ok": true}',
        ),
        ('[{"x": "a]b"}, {"y": "c{d"}] trailing', '[{"x": "a]b"}, {"y": "c{d"}]'),
        # Multiple candidate JSON regions in one response
        ('{"a": 1} {"b": 2}', '{"a": 1}'),
        ('{"first": "}"} trailing {"second": 2}', '{"first": "}"}'),
    ],
)
def test_extract_json_extracts_complete_json(
    text: str,
    expected: str,
) -> None:
    extracted = extract_json(text)
    assert extracted == expected
    json.loads(extracted)


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        # Unterminated string
        ('{"msg": "unterminated }', None),
        ('{"msg": "trailing escape \\"', None),
        # Unbalanced opening braces/brackets
        ('{"a": {"b": 1}', None),
        ('[{"a": 1}', None),
    ],
)
def test_extract_json_returns_none_for_incomplete_input(
    text: str,
    expected: None,
) -> None:
    assert extract_json(text) is expected


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        # Leading unexpected closing delimiter
        ("}", ""),
        # Mismatched closing delimiter returns prefix before mismatch
        ('{"a": [1, 2}', '{"a": [1, 2'),
    ],
)
def test_extract_json_handles_malformed_delimiters(
    text: str,
    expected: str,
) -> None:
    assert extract_json(text) == expected


@pytest.mark.parametrize(
    ("response", "expected"),
    [
        # Plain JSON
        ('{"name": "alice"}', {"name": "alice"}),
        # Markdown-fenced JSON
        ('```json\n{"msg": "hello } world"}\n```', {"msg": "hello } world"}),
        # Markdown-fenced JSON with surrounding prose
        (
            'Here is the result:\n```json\n{"path": "a\\\\", "items": [1, 2]}\n```\nDone.',
            {"path": "a\\", "items": [1, 2]},
        ),
        # Multiple candidate JSON regions (first invalid, second valid dict)
        (
            'Note: {not valid json} then {"answer": "ok"}',
            {"answer": "ok"},
        ),
        # Trailing prose after valid JSON
        ('{"nested": {"k": "v}"}} extra words', {"nested": {"k": "v}"}}),
        # Unterminated string yields None
        ('{"msg": "unterminated }', None),
    ],
)
def test_extract_complete_json_response(
    response: str,
    expected: dict | None,
) -> None:
    node = object.__new__(ParameterExtractorNode)
    assert node._extract_complete_json_response(response) == expected
