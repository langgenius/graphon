"""Unit tests for graphon.nodes.llm.reasoning (pure, node-independent)."""

from graphon.nodes.llm.reasoning import FilterPiece, ThinkStreamFilter, split_reasoning


def filter_chunks(parts: list[str]) -> list[FilterPiece]:
    flt = ThinkStreamFilter()
    pieces: list[FilterPiece] = []
    for part in parts:
        pieces.extend(flt.feed(part))
    pieces.extend(flt.finalize())
    return pieces


def streamed_text(parts: list[str]) -> str:
    return "".join(
        piece.chunk for piece in filter_chunks(parts) if piece.kind == "text"
    )


def streamed_reasoning(parts: list[str]) -> str:
    return "".join(
        piece.chunk for piece in filter_chunks(parts) if piece.kind == "reasoning"
    )


def test_filter_strips_single_block() -> None:
    flt = ThinkStreamFilter()

    pieces = flt.feed("<think>x</think>y")
    assert pieces == [
        FilterPiece(kind="reasoning", chunk="x"),
        FilterPiece(kind="text", chunk="y"),
    ]
    assert flt.finalize() == []


def test_filter_preserves_piece_order_with_interleaved_text() -> None:
    flt = ThinkStreamFilter()

    pieces = flt.feed("a<think>b</think>c")

    assert pieces == [
        FilterPiece(kind="text", chunk="a"),
        FilterPiece(kind="reasoning", chunk="b"),
        FilterPiece(kind="text", chunk="c"),
    ]


def test_filter_passes_through_non_think_angle_brackets() -> None:
    assert streamed_text(["<div>ok"]) == "<div>ok"


def test_filter_passes_through_tags_with_think_prefix() -> None:
    assert (
        streamed_text(["before<think", "ing>idea</thinking>after"])
        == "before<thinking>idea</thinking>after"
    )


def test_filter_strips_tag_split_across_chunks() -> None:
    assert streamed_text(["<thi", "nk>plan</thi", "nk>ans", "wer"]) == "answer"


def test_filter_handles_tag_attributes() -> None:
    assert streamed_text(['<think foo="x">p</think>hi']) == "hi"


def test_filter_handles_multiple_blocks() -> None:
    assert streamed_text(["<think>a</think>X<think>b</think>Y"]) == "XY"


def test_filter_drops_unclosed_trailing_think() -> None:
    assert streamed_text(["hi<think>tail"]) == "hi"


def test_filter_strips_leading_whitespace_after_reasoning() -> None:
    assert streamed_text(["<think>r</think>", "\n", "answer"]) == "answer"


def test_split_reasoning_strips_closed_block() -> None:
    clean, reasoning = split_reasoning("<think>a</think>hello", "separated")

    assert clean == "hello"
    assert reasoning == "a"


def test_split_reasoning_joins_multiple_blocks() -> None:
    clean, reasoning = split_reasoning(
        "<think>a</think>X<think>b</think>Y", "separated"
    )

    assert clean == "XY"
    assert reasoning == "a\nb"


def test_split_reasoning_strips_unclosed_trailing_block() -> None:
    clean, reasoning = split_reasoning("hello<think>oops", "separated")

    assert clean == "hello"
    assert reasoning == "oops"


def test_split_reasoning_without_think_is_unchanged() -> None:
    clean, reasoning = split_reasoning("plain text", "separated")

    assert clean == "plain text"
    assert reasoning == ""


def test_split_reasoning_tagged_is_noop() -> None:
    clean, reasoning = split_reasoning("<think>a</think>hi", "tagged")

    assert clean == "<think>a</think>hi"
    assert reasoning == ""


def test_filter_is_case_insensitive() -> None:
    assert streamed_text(["<THINK>x</THINK>y"]) == "y"


def test_filter_keeps_discarding_on_false_partial_close() -> None:
    # "</thi" looks like a closing tag start but turns into "</this", which is
    # still reasoning and must stay discarded.
    assert streamed_text(["<think>a</thi", "s b</think>c"]) == "c"


def test_filter_releases_dangling_open_bracket_as_literal() -> None:
    # A "<" that never grows into "<think" is literal text, not a held tag.
    assert streamed_text(["a<", "b"]) == "a<b"


def test_filter_keeps_malformed_open_tag_with_nested_bracket() -> None:
    assert streamed_text(["x<think <y", ">secret</think>z"]) == (
        "x<think <y>secret</think>z"
    )


def test_filter_releases_overlong_partial_open_tag_as_literal() -> None:
    partial = "<think " + ("x" * 600)

    assert streamed_text(["a", partial, " end"]) == f"a{partial} end"


def test_filter_handles_empty_input() -> None:
    flt = ThinkStreamFilter()

    assert flt.feed("") == []
    assert flt.finalize() == []


def test_filter_emits_nothing_for_reasoning_only_output() -> None:
    assert streamed_text(["<think>just reasoning</think>"]) == ""


def test_filter_strips_block_streamed_character_by_character() -> None:
    assert streamed_text(list("<think>plan</think>answer")) == "answer"


def test_split_reasoning_is_case_insensitive() -> None:
    clean, reasoning = split_reasoning("<THINK>a</THINK>hi", "separated")

    assert clean == "hi"
    assert reasoning == "a"


def test_split_reasoning_keeps_tags_with_think_prefix() -> None:
    text = "before<thinking>idea</thinking>after"

    clean, reasoning = split_reasoning(text, "separated")

    assert clean == text
    assert reasoning == ""


def test_split_reasoning_keeps_malformed_open_tag_with_nested_bracket() -> None:
    text = "x<think <y>secret</think>z"

    clean, reasoning = split_reasoning(text, "separated")

    assert clean == text
    assert reasoning == ""


def test_filter_streams_reasoning_of_single_block() -> None:
    assert streamed_reasoning(["<think>plan</think>answer"]) == "plan"


def test_filter_streams_reasoning_split_across_chunks() -> None:
    assert streamed_reasoning(["<thi", "nk>plan</thi", "nk>ans", "wer"]) == "plan"


def test_filter_streams_reasoning_with_tag_attributes() -> None:
    assert streamed_reasoning(['<think foo="x">p</think>hi']) == "p"


def test_filter_streams_reasoning_of_multiple_blocks_concatenated() -> None:
    # Live stream concatenates without the "\n" join split_reasoning applies.
    assert streamed_reasoning(["<think>a</think>X<think>b</think>Y"]) == "ab"


def test_filter_streams_unclosed_trailing_reasoning_on_finalize() -> None:
    # Behavior change vs #171: truncated reasoning is handed out, not dropped.
    flt = ThinkStreamFilter()

    pieces = flt.feed("hi<think>tail")
    assert pieces == [
        FilterPiece(kind="text", chunk="hi"),
        FilterPiece(kind="reasoning", chunk="tail"),
    ]
    assert flt.finalize() == []


def test_filter_streams_reasoning_held_partial_close_on_finalize() -> None:
    # A partial "</thi" held when the stream ends is truncated reasoning.
    flt = ThinkStreamFilter()

    assert flt.feed("<think>ab</thi") == [FilterPiece(kind="reasoning", chunk="ab")]
    assert flt.finalize() == [FilterPiece(kind="reasoning", chunk="</thi")]


def test_filter_streams_reasoning_across_false_partial_close() -> None:
    # "</thi" that grows into "</this" stays reasoning, content after too.
    assert streamed_reasoning(["<think>a</thi", "s b</think>c"]) == "a</this b"
    assert streamed_text(["<think>a</thi", "s b</think>c"]) == "c"


def test_filter_streams_no_reasoning_without_think() -> None:
    assert streamed_reasoning(["plain ", "text"]) == ""


def test_filter_streams_reasoning_only_output() -> None:
    assert streamed_reasoning(["<think>just reasoning</think>"]) == "just reasoning"
    assert streamed_text(["<think>just reasoning</think>"]) == ""
