from collections.abc import Sequence
from typing import Any

import pytest

from graphon import variables
from graphon.variables import TypedValue, ValueType
from graphon.variables.declaration import Variable


def test_replacing_a_file_leaves_the_original_declaration_unchanged() -> None:
    file_type = ValueType("file")
    receipt = variables.FileReference(
        content_id="doc:7/A", mime_type="application/pdf", display_name="receipt.pdf"
    )
    original = Variable("receipt", file_type, TypedValue(file_type, receipt))
    revised_receipt = variables.FileReference(
        content_id="doc:7/B", mime_type="application/pdf", display_name="receipt.pdf"
    )
    updated = original.with_value(TypedValue(file_type, revised_receipt))

    assert original.value is not None
    reference = original.value.contents
    assert isinstance(reference, variables.FileReference)
    assert reference.content_id == "doc:7/A"
    assert reference.mime_type == "application/pdf"
    assert reference.display_name == "receipt.pdf"
    assert updated.value == TypedValue(file_type, revised_receipt)
    assert updated != original
    with pytest.raises(ValueError, match="type"):
        updated.with_value(TypedValue(ValueType("string"), "receipt.pdf"))


def test_display_name_affects_equality_for_the_same_content_id() -> None:
    unnamed_reference = variables.FileReference("doc:7")
    named_reference = variables.FileReference("doc:7", display_name="notes.txt")

    assert unnamed_reference.mime_type is None
    assert unnamed_reference.content_id == named_reference.content_id
    assert named_reference != unnamed_reference
    assert named_reference == variables.FileReference("doc:7", display_name="notes.txt")


@pytest.mark.parametrize("content_id", ["", None, 7, ["doc:7"]])
def test_content_id_must_be_a_nonempty_string(content_id: Any) -> None:
    with pytest.raises(ValueError, match="content_id"):
        variables.FileReference(content_id)


@pytest.mark.parametrize("field", ["mime_type", "display_name"])
def test_file_metadata_cannot_retain_mutable_collections(field: str) -> None:
    metadata: dict[str, Any] = {field: ["text/plain"]}
    with pytest.raises(TypeError, match=field):
        variables.FileReference("doc:7", **metadata)


@pytest.mark.parametrize("field", ["content_id", "mime_type", "display_name"])
def test_file_references_are_immutable(field: str) -> None:
    reference = variables.FileReference("doc:7")
    with pytest.raises(AttributeError):
        setattr(reference, field, "changed")


def test_nested_file_arrays_keep_empty_rows_and_detach_from_input_lists() -> None:
    files = ValueType("array", ValueType("file"))
    batches = ValueType("array", files)
    receipt = variables.FileReference("doc:7", mime_type="application/pdf")
    rows = [[], [receipt]]
    attachments = Variable("attachments", batches, TypedValue(batches, rows))
    rows[1].clear()
    rows.clear()

    assert attachments.value is not None
    assert attachments.value.type == batches
    contents = attachments.value.contents
    assert isinstance(contents, Sequence)
    assert len(contents[0]) == 0
    assert contents[1][0] == receipt
    with pytest.raises(TypeError):
        contents[1][0] = None
    with pytest.raises(ValueError, match="file"):
        TypedValue(batches, [[receipt], [receipt, "receipt.pdf"]])
    with pytest.raises(ValueError, match="type"):
        attachments.with_value(TypedValue(files, []))


def test_object_fields_can_hold_files_without_sharing_mutable_inputs() -> None:
    receipt = variables.FileReference("doc:7")
    order = {"attachments": [receipt]}
    value = TypedValue(ValueType("object"), order)
    order["attachments"].clear()

    assert value == TypedValue(ValueType("object"), {"attachments": [receipt]})
    with pytest.raises(ValueError, match="object"):
        TypedValue(ValueType("object"), receipt)


@pytest.mark.parametrize("contents", [object(), {"content_id": "doc:7"}])
def test_file_values_reject_objects_that_are_not_references(contents: object) -> None:
    with pytest.raises(ValueError, match="file"):
        TypedValue(ValueType("file"), contents)
