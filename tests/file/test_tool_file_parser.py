import pytest

from graphon.file import tool_file_parser
from graphon.file.tool_file_parser import (
    ToolFileManagerFactoryNotSetError,
    get_tool_file_manager_factory,
    require_tool_file_manager_factory,
    set_tool_file_manager_factory,
)

pytestmark = pytest.mark.usefixtures("reset_file_manager_registry")


@pytest.fixture
def reset_file_manager_registry(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        tool_file_parser,
        "_tool_file_manager_factory_registry",
        tool_file_parser._ToolFileManagerFactoryRegistry(),
    )


def test_get_returns_none_when_no_factory_is_configured() -> None:
    assert get_tool_file_manager_factory() is None


def test_require_raises_clear_error_when_factory_is_missing() -> None:
    with pytest.raises(ToolFileManagerFactoryNotSetError, match="not configured"):
        require_tool_file_manager_factory()


def test_set_tool_file_manager_factory_preserves_compatibility() -> None:
    def factory() -> str:
        return "configured"

    set_tool_file_manager_factory(factory)

    assert get_tool_file_manager_factory() is factory
    assert require_tool_file_manager_factory()() == "configured"
