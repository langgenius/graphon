from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class FileReference:
    """A host's opaque ID for specific file content and its known metadata."""

    content_id: str
    mime_type: str | None = None
    display_name: str | None = None

    def __post_init__(self) -> None:
        if type(self.content_id) is not str or not self.content_id:
            msg = "content_id must be a non-empty string"
            raise ValueError(msg)
        if self.mime_type is not None and type(self.mime_type) is not str:
            msg = "mime_type must be a string or None"
            raise TypeError(msg)
        if self.display_name is not None and type(self.display_name) is not str:
            msg = "display_name must be a string or None"
            raise TypeError(msg)
