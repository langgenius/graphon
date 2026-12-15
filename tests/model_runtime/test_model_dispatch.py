import inspect
import logging
import weakref
from collections.abc import Generator, Mapping, Sequence
from decimal import Decimal
from io import BytesIO
from typing import IO, Any, cast

import pytest
from pydantic import JsonValue

from graphon.model_runtime.callbacks.base_callback import Callback
from graphon.model_runtime.entities.common_entities import I18nObject
from graphon.model_runtime.entities.llm_entities import (
    LLMResult,
    LLMResultChunk,
    LLMResultChunkDelta,
    LLMResultChunkWithStructuredOutput,
    LLMResultWithStructuredOutput,
    LLMUsage,
)
from graphon.model_runtime.entities.message_entities import (
    AssistantPromptMessage,
    PromptMessage,
    PromptMessageContentUnionTypes,
    PromptMessageTool,
    TextPromptMessageContent,
    UserPromptMessage,
)
from graphon.model_runtime.entities.model_entities import AIModelEntity, ModelType
from graphon.model_runtime.entities.provider_entities import (
    FieldModelSchema,
    ModelCredentialSchema,
    ProviderCredentialSchema,
    ProviderEntity,
)
from graphon.model_runtime.entities.rerank_entities import (
    MultimodalRerankInput,
    RerankDocument,
    RerankResult,
)
from graphon.model_runtime.entities.text_embedding_entities import (
    EmbeddingInputType,
    EmbeddingResult,
    EmbeddingUsage,
)
from graphon.model_runtime.errors.invoke import InvokeError
from graphon.model_runtime.model_providers.base.ai_model import AIModel
from graphon.model_runtime.model_providers.base.large_language_model import (
    LargeLanguageModel,
)
from graphon.model_runtime.model_providers.base.moderation_model import (
    ModerationModel,
)
from graphon.model_runtime.model_providers.base.rerank_model import RerankModel
from graphon.model_runtime.model_providers.base.speech2text_model import (
    Speech2TextModel,
)
from graphon.model_runtime.model_providers.base.text_embedding_model import (
    TextEmbeddingModel,
)
from graphon.model_runtime.model_providers.base.tts_model import TTSModel
from graphon.model_runtime.model_providers.model_provider_factory import (
    ModelProviderFactory,
)
from graphon.model_runtime.protocols.llm_runtime import LLMModelRuntime
from graphon.model_runtime.protocols.tts_runtime import TTSChunk, TTSModelVoice


class ProviderRuntimeStub:
    def __init__(
        self,
        *,
        providers: Sequence[ProviderEntity] = (),
        provider_icon: tuple[bytes, str] = (b"", ""),
        model_schema: AIModelEntity | None = None,
    ) -> None:
        self._providers = tuple(providers)
        self._provider_icon = provider_icon
        self._model_schema = model_schema
        self.provider_credential_validations: list[dict[str, Any]] = []
        self.model_credential_validations: list[dict[str, Any]] = []
        self.provider_icon_requests: list[dict[str, str]] = []
        self.model_schema_requests: list[dict[str, Any]] = []

    def fetch_model_providers(self) -> tuple[ProviderEntity, ...]:
        return self._providers

    def get_provider_icon(
        self,
        *,
        provider: str,
        icon_type: str,
        lang: str,
    ) -> tuple[bytes, str]:
        self.provider_icon_requests.append(
            {
                "provider": provider,
                "icon_type": icon_type,
                "lang": lang,
            },
        )
        return self._provider_icon

    def validate_provider_credentials(
        self,
        *,
        provider: str,
        credentials: dict[str, Any],
    ) -> None:
        self.provider_credential_validations.append(
            {
                "provider": provider,
                "credentials": credentials,
            },
        )

    def validate_model_credentials(
        self,
        *,
        provider: str,
        model_type: ModelType,
        model: str,
        credentials: dict[str, Any],
    ) -> None:
        self.model_credential_validations.append(
            {
                "provider": provider,
                "model_type": model_type,
                "model": model,
                "credentials": credentials,
            },
        )

    def get_model_schema(
        self,
        *,
        provider: str,
        model_type: ModelType,
        model: str,
        credentials: dict[str, Any],
    ) -> AIModelEntity | None:
        self.model_schema_requests.append(
            {
                "provider": provider,
                "model_type": model_type,
                "model": model,
                "credentials": credentials,
            },
        )
        return self._model_schema


class LLMRuntimeStub(ProviderRuntimeStub):
    def invoke_llm(
        self,
        *,
        provider: str,
        model: str,
        credentials: dict[str, Any],
        model_parameters: dict[str, Any],
        prompt_messages: Sequence[PromptMessage],
        tools: list[PromptMessageTool] | None,
        stop: Sequence[str] | None,
        stream: bool,
        request_metadata: Mapping[str, object] | None = None,
    ) -> LLMResult | Generator[LLMResultChunk, None, None]:
        _ = provider, credentials, model_parameters, tools, stop, stream
        _ = request_metadata
        return LLMResult(
            model=model,
            prompt_messages=list(prompt_messages),
            message=AssistantPromptMessage(content="ok"),
            usage=LLMUsage.empty_usage(),
        )

    def get_llm_num_tokens(
        self,
        *,
        provider: str,
        model_type: ModelType,
        model: str,
        credentials: dict[str, Any],
        prompt_messages: Sequence[PromptMessage],
        tools: Sequence[PromptMessageTool] | None,
    ) -> int:
        _ = provider, model_type, model, credentials, prompt_messages, tools
        return 7

    def invoke_llm_with_structured_output(
        self,
        *,
        provider: str,
        model: str,
        credentials: dict[str, Any],
        json_schema: dict[str, Any],
        model_parameters: dict[str, Any],
        prompt_messages: Sequence[PromptMessage],
        stop: Sequence[str] | None,
        stream: bool,
    ) -> (
        LLMResultWithStructuredOutput
        | Generator[LLMResultChunkWithStructuredOutput, None, None]
    ):
        _ = provider, credentials, json_schema, model_parameters, stop, stream
        return LLMResultWithStructuredOutput(
            model=model,
            prompt_messages=list(prompt_messages),
            message=AssistantPromptMessage(content="ok"),
            usage=LLMUsage.empty_usage(),
            structured_output={"ok": True},
        )


class StreamingLLMRuntimeStub(LLMRuntimeStub):
    def __init__(
        self,
        chunks: Sequence[LLMResultChunk],
        *,
        fail_after_chunks: bool = False,
    ) -> None:
        super().__init__()
        self.chunks = tuple(chunks)
        self._fail_after_chunks = fail_after_chunks

    def invoke_llm(
        self,
        *,
        provider: str,
        model: str,
        credentials: dict[str, Any],
        model_parameters: dict[str, Any],
        prompt_messages: Sequence[PromptMessage],
        tools: list[PromptMessageTool] | None,
        stop: Sequence[str] | None,
        stream: bool,
        request_metadata: Mapping[str, object] | None = None,
    ) -> Generator[LLMResultChunk, None, None]:
        _ = provider, model, credentials, model_parameters, prompt_messages
        _ = tools, stop, stream, request_metadata
        yield from self.chunks
        if self._fail_after_chunks:
            msg = "stream failed"
            raise RuntimeError(msg)


class RecordingCallback(Callback):
    def __init__(self) -> None:
        self.after_results: list[LLMResult] = []
        self.invoke_errors: list[Exception] = []

    def on_before_invoke(
        self,
        llm_instance: AIModel,
        model: str,
        credentials: dict,
        prompt_messages: Sequence[PromptMessage],
        model_parameters: dict,
        tools: list[PromptMessageTool] | None = None,
        stop: Sequence[str] | None = None,
        stream: bool = True,
        user: str | None = None,
        request_metadata: Mapping[str, object] | None = None,
    ) -> None:
        _ = (
            llm_instance,
            model,
            credentials,
            prompt_messages,
            model_parameters,
            tools,
            stop,
            stream,
            user,
            request_metadata,
        )

    def on_new_chunk(
        self,
        llm_instance: AIModel,
        chunk: LLMResultChunk,
        model: str,
        credentials: dict,
        prompt_messages: Sequence[PromptMessage],
        model_parameters: dict,
        tools: list[PromptMessageTool] | None = None,
        stop: Sequence[str] | None = None,
        stream: bool = True,
        user: str | None = None,
        request_metadata: Mapping[str, object] | None = None,
    ) -> None:
        _ = (
            llm_instance,
            chunk,
            model,
            credentials,
            prompt_messages,
            model_parameters,
            tools,
            stop,
            stream,
            user,
            request_metadata,
        )

    def on_after_invoke(
        self,
        llm_instance: AIModel,
        result: LLMResult,
        model: str,
        credentials: dict,
        prompt_messages: Sequence[PromptMessage],
        model_parameters: dict,
        tools: list[PromptMessageTool] | None = None,
        stop: Sequence[str] | None = None,
        stream: bool = True,
        user: str | None = None,
        request_metadata: Mapping[str, object] | None = None,
    ) -> None:
        _ = (
            llm_instance,
            model,
            credentials,
            prompt_messages,
            model_parameters,
            tools,
            stop,
            stream,
            user,
            request_metadata,
        )
        self.after_results.append(result)

    def on_invoke_error(
        self,
        llm_instance: AIModel,
        ex: Exception,
        model: str,
        credentials: dict,
        prompt_messages: Sequence[PromptMessage],
        model_parameters: dict,
        tools: list[PromptMessageTool] | None = None,
        stop: Sequence[str] | None = None,
        stream: bool = True,
        user: str | None = None,
        request_metadata: Mapping[str, object] | None = None,
    ) -> None:
        _ = (
            llm_instance,
            model,
            credentials,
            prompt_messages,
            model_parameters,
            tools,
            stop,
            stream,
            user,
            request_metadata,
        )
        self.invoke_errors.append(ex)


def make_chunk(
    *,
    model: str,
    content: str | list[PromptMessageContentUnionTypes] | None,
    usage: LLMUsage | None = None,
    system_fingerprint: str | None = None,
    tool_calls: list[AssistantPromptMessage.ToolCall] | None = None,
    opaque_body: JsonValue = None,
) -> LLMResultChunk:
    return LLMResultChunk(
        model=model,
        delta=LLMResultChunkDelta(
            index=0,
            message=AssistantPromptMessage(
                content=content, tool_calls=tool_calls or [], opaque_body=opaque_body
            ),
            usage=usage,
        ),
        system_fingerprint=system_fingerprint,
    )


class EmbeddingRuntimeStub(ProviderRuntimeStub):
    def invoke_text_embedding(
        self,
        *,
        provider: str,
        model: str,
        credentials: dict[str, Any],
        texts: list[str],
        input_type: EmbeddingInputType,
        request_metadata: Mapping[str, object] | None = None,
    ) -> EmbeddingResult:
        _ = provider, model, credentials, texts, input_type, request_metadata
        return EmbeddingResult(
            model=model,
            embeddings=[[0.1, 0.2]],
            usage=EmbeddingUsage(
                tokens=1,
                total_tokens=1,
                unit_price=Decimal(0),
                price_unit=Decimal(0),
                total_price=Decimal(0),
                currency="USD",
                latency=0.0,
            ),
        )

    def invoke_multimodal_embedding(
        self,
        *,
        provider: str,
        model: str,
        credentials: dict[str, Any],
        documents: list[dict[str, Any]],
        input_type: EmbeddingInputType,
        request_metadata: Mapping[str, object] | None = None,
    ) -> EmbeddingResult:
        _ = provider, model, credentials, documents, input_type, request_metadata
        return EmbeddingResult(
            model=model,
            embeddings=[[0.1, 0.2]],
            usage=EmbeddingUsage(
                tokens=1,
                total_tokens=1,
                unit_price=Decimal(0),
                price_unit=Decimal(0),
                total_price=Decimal(0),
                currency="USD",
                latency=0.0,
            ),
        )

    def get_text_embedding_num_tokens(
        self,
        *,
        provider: str,
        model: str,
        credentials: dict[str, Any],
        texts: list[str],
    ) -> list[int]:
        _ = provider, model, credentials, texts
        return [3]


class TTSRuntimeStub(ProviderRuntimeStub):
    def invoke_tts(
        self,
        *,
        provider: str,
        model: str,
        credentials: dict[str, Any],
        content_text: str,
        voice: str,
        request_metadata: Mapping[str, object] | None = None,
    ) -> list[TTSChunk]:
        _ = provider, model, credentials, content_text, voice, request_metadata
        return [TTSChunk(data=b"audio", mime_type="audio/wav")]

    def get_tts_model_voices(
        self,
        *,
        provider: str,
        model: str,
        credentials: dict[str, Any],
        language: str | None,
    ) -> list[TTSModelVoice]:
        _ = provider, model, credentials, language
        return [{"name": "Nova", "value": "nova"}]


class ModerationRuntimeStub(ProviderRuntimeStub):
    def invoke_moderation(
        self,
        *,
        provider: str,
        model: str,
        credentials: dict[str, Any],
        text: str,
        request_metadata: Mapping[str, object] | None = None,
    ) -> bool:
        _ = provider, model, credentials, text, request_metadata
        return True


class RerankRuntimeStub(ProviderRuntimeStub):
    def invoke_rerank(
        self,
        *,
        provider: str,
        model: str,
        credentials: dict[str, Any],
        query: str,
        docs: list[str],
        score_threshold: float | None,
        top_n: int | None,
        request_metadata: Mapping[str, object] | None = None,
    ) -> RerankResult:
        _ = provider, credentials, query, score_threshold, top_n, request_metadata
        return RerankResult(
            model=model,
            docs=[RerankDocument(index=0, text=docs[0], score=0.9)],
        )

    def invoke_multimodal_rerank(
        self,
        *,
        provider: str,
        model: str,
        credentials: dict[str, Any],
        query: MultimodalRerankInput,
        docs: list[MultimodalRerankInput],
        score_threshold: float | None,
        top_n: int | None,
        request_metadata: Mapping[str, object] | None = None,
    ) -> RerankResult:
        _ = provider, credentials, query, score_threshold, top_n, request_metadata
        return RerankResult(
            model=model,
            docs=[RerankDocument(index=0, text=docs[0]["content"], score=0.9)],
        )


class SpeechToTextRuntimeStub(ProviderRuntimeStub):
    def invoke_speech_to_text(
        self,
        *,
        provider: str,
        model: str,
        credentials: dict[str, Any],
        file: IO[bytes],
        request_metadata: Mapping[str, object] | None = None,
    ) -> str:
        _ = provider, model, credentials, file, request_metadata
        return "transcript"


@pytest.mark.parametrize(
    ("raw_model_type", "expected_model_type"),
    [
        (ModelType.LLM.value, ModelType.LLM),
        (ModelType.TEXT_EMBEDDING.value, ModelType.TEXT_EMBEDDING),
        (ModelType.RERANK.value, ModelType.RERANK),
        ("speech2text", ModelType.SPEECH2TEXT),
        ("moderation", ModelType.MODERATION),
        ("tts", ModelType.TTS),
    ],
)
def test_model_type_accepts_canonical_values(
    raw_model_type: str,
    expected_model_type: ModelType,
) -> None:
    assert ModelType(raw_model_type) == expected_model_type


@pytest.mark.parametrize(
    "legacy_model_type",
    [
        "text-generation",
        "embeddings",
        "reranking",
    ],
)
def test_model_type_rejects_legacy_origin_model_type_aliases(
    legacy_model_type: str,
) -> None:
    with pytest.raises(ValueError, match="is not a valid ModelType"):
        ModelType(legacy_model_type)


@pytest.mark.parametrize(
    ("model_type", "expected_origin_model_type"),
    [
        (ModelType.LLM, "text-generation"),
        (ModelType.TEXT_EMBEDDING, "embeddings"),
        (ModelType.RERANK, "reranking"),
        (ModelType.SPEECH2TEXT, "speech2text"),
        (ModelType.MODERATION, "moderation"),
        (ModelType.TTS, "tts"),
    ],
)
def test_model_type_to_origin_model_type_uses_model_map(
    model_type: ModelType,
    expected_origin_model_type: str,
) -> None:
    assert model_type.to_origin_model_type() == expected_origin_model_type


def test_model_provider_factory_accepts_provider_only_runtime_surface() -> None:
    provider = ProviderEntity(
        provider="test-provider",
        label=I18nObject(en_US="Test Provider"),
        supported_model_types=[ModelType.LLM],
        configurate_methods=[],
        provider_credential_schema=ProviderCredentialSchema(
            credential_form_schemas=[],
        ),
        model_credential_schema=ModelCredentialSchema(
            model=FieldModelSchema(label=I18nObject(en_US="Model")),
            credential_form_schemas=[],
        ),
    )
    runtime = ProviderRuntimeStub(
        providers=[provider],
        provider_icon=(b"icon-bytes", "svg"),
    )
    factory = ModelProviderFactory(runtime=runtime)

    assert list(factory.get_providers()) == [provider]
    assert list(factory.get_model_providers()) == [provider]
    assert factory.get_provider_schema("test-provider") is provider
    assert factory.get_model_provider("test-provider") is provider
    assert (
        factory.provider_credentials_validate(
            provider="test-provider",
            credentials={},
        )
        == {}
    )
    assert (
        factory.model_credentials_validate(
            provider="test-provider",
            model_type=ModelType.LLM,
            model="fake-chat",
            credentials={},
        )
        == {}
    )
    assert (
        factory.get_model_schema(
            provider="test-provider",
            model_type=ModelType.LLM,
            model="fake-chat",
            credentials={},
        )
        is None
    )
    assert factory.get_models(model_type=ModelType.LLM) == [
        provider.to_simple_provider(),
    ]
    assert factory.get_provider_icon("test-provider", "icon", "en") == (
        b"icon-bytes",
        "svg",
    )
    assert runtime.provider_credential_validations == [
        {
            "provider": "test-provider",
            "credentials": {},
        },
    ]
    assert runtime.model_credential_validations == [
        {
            "provider": "test-provider",
            "model_type": ModelType.LLM,
            "model": "fake-chat",
            "credentials": {},
        },
    ]


def test_large_language_model_accepts_llm_only_runtime_surface() -> None:
    provider = ProviderEntity(
        provider="test-provider",
        label=I18nObject(en_US="Test Provider"),
        supported_model_types=[ModelType.LLM],
        configurate_methods=[],
    )
    runtime = cast("LLMModelRuntime", LLMRuntimeStub())
    model = LargeLanguageModel(provider_schema=provider, model_runtime=runtime)

    result = cast(
        "LLMResult",
        model.invoke(
            model="fake-chat",
            credentials={},
            prompt_messages=(UserPromptMessage(content="hello"),),
            stream=False,
        ),
    )

    assert result.message.content == "ok"
    assert (
        model.get_num_tokens(
            model="fake-chat",
            credentials={},
            prompt_messages=(UserPromptMessage(content="hello"),),
        )
        == 7
    )


@pytest.mark.parametrize("split_tool_call", [False, True])
def test_large_language_model_stream_after_invoke_preserves_chunk_state(
    split_tool_call: bool,
) -> None:
    provider = ProviderEntity(
        provider="test-provider",
        label=I18nObject(en_US="Test Provider"),
        supported_model_types=[ModelType.LLM],
        configurate_methods=[],
    )
    usage = LLMUsage.empty_usage().model_copy(
        update={"prompt_tokens": 1, "total_tokens": 1},
    )
    list_content: list[PromptMessageContentUnionTypes] = [
        TextPromptMessageContent(data=" there"),
    ]
    tool_calls = [
        AssistantPromptMessage.ToolCall(
            id=f"call-{index}",
            type="function",
            function=AssistantPromptMessage.ToolCall.ToolCallFunction(
                name="lookup", arguments=arguments
            ),
        )
        for index, arguments in enumerate(['{ "city": "Paris" }', '{"city":"Rome"}'])
    ]
    first_chunk_tool_calls = [tool_calls[0].model_copy(deep=True)]
    second_chunk_tool_calls = [tool_calls[1].model_copy(deep=True)]
    if split_tool_call:
        first_chunk_tool_calls[0].function.arguments = '{ "city": '
        second_chunk_tool_calls.append(
            AssistantPromptMessage.ToolCall(
                id=tool_calls[0].id,
                type="function",
                function=AssistantPromptMessage.ToolCall.ToolCallFunction(
                    name="", arguments='"Paris" }'
                ),
            )
        )
    runtime = cast(
        "LLMModelRuntime",
        StreamingLLMRuntimeStub([
            make_chunk(
                model="first-model",
                content="hi",
                system_fingerprint="fp-1",
                tool_calls=first_chunk_tool_calls,
            ),
            make_chunk(
                model="second-model",
                content=list_content,
                usage=usage,
                system_fingerprint="fp-2",
                tool_calls=second_chunk_tool_calls,
            ),
        ]),
    )
    model = LargeLanguageModel(provider_schema=provider, model_runtime=runtime)
    prompt_messages: Sequence[PromptMessage] = (UserPromptMessage(content="hello"),)
    callback = RecordingCallback()

    result = model.invoke(
        model="fake-chat",
        credentials={},
        prompt_messages=prompt_messages,
        stream=True,
        callbacks=[callback],
    )

    emitted_chunks = list(cast("Generator[LLMResultChunk, None, None]", result))

    assert [chunk.prompt_messages for chunk in emitted_chunks] == [
        prompt_messages,
        prompt_messages,
    ]
    assert len(callback.after_results) == 1
    after_result = callback.after_results[0]
    assert after_result.model == "second-model"
    assert after_result.message.content == [
        TextPromptMessageContent(data="hi"),
        *list_content,
    ]
    assert after_result.usage == usage
    assert after_result.system_fingerprint == "fp-2"
    assert after_result.message.tool_calls == tool_calls


@pytest.mark.parametrize("stream", [True, False])
def test_large_language_model_replaces_named_tool_call_snapshots(stream: bool) -> None:
    provider = ProviderEntity(
        provider="test-provider",
        label=I18nObject(en_US="Test Provider"),
        supported_model_types=[ModelType.LLM],
        configurate_methods=[],
    )
    calls = [
        AssistantPromptMessage.ToolCall(
            id=call_id,
            type="function",
            function=AssistantPromptMessage.ToolCall.ToolCallFunction(
                name=name, arguments=arguments
            ),
        )
        for call_id, name, arguments in (
            ("first", "lookup", '{"text":"a'),
            ("second", "lookup", '{"city":"Rome"}'),
            ("first", "lookup", '{"text":"aa"}'),
            ("first", "lookup", '{"text":"aa"}'),
            ("third", "lookup", '{"text":"'),
            ("third", "", "aa"),
            ("third", "", "aa"),
            ("third", "", '"}'),
        )
    ]
    runtime = StreamingLLMRuntimeStub([
        make_chunk(model="test-model", content="", tool_calls=[call]) for call in calls
    ])
    model = LargeLanguageModel(
        provider_schema=provider, model_runtime=cast("LLMModelRuntime", runtime)
    )
    callback = RecordingCallback()

    result = model.invoke(
        model="test-model",
        credentials={},
        prompt_messages=[],
        stream=stream,
        callbacks=[callback],
    )
    if stream:
        list(cast("Generator[LLMResultChunk, None, None]", result))

    assert len(callback.after_results) == 1
    assert [
        (call.id, call.function.name, call.function.arguments)
        for call in callback.after_results[0].message.tool_calls
    ] == [
        ("first", "lookup", '{"text":"aa"}'),
        ("second", "lookup", '{"city":"Rome"}'),
        ("third", "lookup", '{"text":"aaaa"}'),
    ]
    assert calls[0].function.arguments == '{"text":"a'


def test_large_language_model_without_callbacks_releases_consumed_content(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(
        logging.INFO,
        logger="graphon.model_runtime.model_providers.base.large_language_model",
    )
    references: list[weakref.ReferenceType[TextPromptMessageContent]] = []

    class TextChunkRuntime(LLMRuntimeStub):
        def invoke_llm(self, **_: Any) -> Generator[LLMResultChunk, None, None]:
            for index in range(8):
                content = TextPromptMessageContent(data=str(index))
                references.append(weakref.ref(content))
                yield make_chunk(model="test-model", content=[content])

    provider = ProviderEntity(
        provider="test-provider",
        label=I18nObject(en_US="Test Provider"),
        supported_model_types=[ModelType.LLM],
        configurate_methods=[],
    )
    model = LargeLanguageModel(
        provider_schema=provider,
        model_runtime=cast("LLMModelRuntime", TextChunkRuntime()),
    )
    result = model.invoke(
        model="test-model", credentials={}, prompt_messages=[], callbacks=[]
    )

    chunk_count = 0
    for chunk_count, chunk in enumerate(
        cast("Generator[LLMResultChunk, None, None]", result), start=1
    ):
        assert chunk.delta.message.content == [
            TextPromptMessageContent(data=str(chunk_count - 1))
        ]
        assert sum(reference() is not None for reference in references) <= 2
    assert chunk_count == 8


SIGNED_RESPONSE: JsonValue = {
    "assistant_blocks": [{"type": "thinking", "signature": "sig-1"}]
}
REDACTED_RESPONSE: JsonValue = {
    "assistant_blocks": [{"type": "redacted_thinking", "data": "enc-1"}]
}


@pytest.mark.parametrize(
    ("bodies", "expected"),
    [
        ([None, SIGNED_RESPONSE], SIGNED_RESPONSE),
        ([None], None),
        ([REDACTED_RESPONSE, None], REDACTED_RESPONSE),
    ],
    ids=["last-chunk", "no-body", "first-chunk"],
)
def test_stream_callback_preserves_assistant_blocks(
    bodies: list[JsonValue], expected: JsonValue
) -> None:
    provider = ProviderEntity(
        provider="test-provider",
        label=I18nObject(en_US="Test Provider"),
        supported_model_types=[ModelType.LLM],
        configurate_methods=[],
    )
    runtime = StreamingLLMRuntimeStub([
        make_chunk(model="test-model", content="hello", opaque_body=body)
        for body in bodies
    ])
    model = LargeLanguageModel(
        provider_schema=provider, model_runtime=cast("LLMModelRuntime", runtime)
    )
    callback = RecordingCallback()
    chunks = model.invoke(
        model="test-model",
        credentials={},
        prompt_messages=[UserPromptMessage(content="hi")],
        stream=True,
        callbacks=[callback],
    )
    assert not isinstance(chunks, LLMResult)
    list(chunks)

    assert callback.after_results[0].message.opaque_body == expected


@pytest.mark.parametrize("stream", [True, False])
@pytest.mark.parametrize("mixed_content", [True, False])
@pytest.mark.parametrize("opaque_body", [{"signature": "s"}, {}, [], "", 0, False])
def test_large_language_model_uses_last_opaque_body_per_invocation(
    stream: bool,
    mixed_content: bool,
    opaque_body: JsonValue,
) -> None:
    provider = ProviderEntity(
        provider="test-provider",
        label=I18nObject(en_US="Test Provider"),
        supported_model_types=[ModelType.LLM],
        configurate_methods=[],
    )
    runtime = StreamingLLMRuntimeStub([])
    model = LargeLanguageModel(
        provider_schema=provider,
        model_runtime=cast("LLMModelRuntime", runtime),
    )
    callback = RecordingCallback()
    for snapshot in (opaque_body, None):
        content_block = TextPromptMessageContent(data="", opaque_body=snapshot)
        chunk_contents: list[str | list[PromptMessageContentUnionTypes]] = (
            ["answer", [content_block], "tail", ""]
            if mixed_content
            else ["answer", "", "", ""]
        )
        runtime.chunks = tuple(
            LLMResultChunk.model_validate({
                "model": "test-model",
                "delta": {
                    "index": index,
                    "message": {
                        "content": chunk_contents[index],
                        "opaque_body": chunk_snapshot,
                    },
                },
            })
            for index, chunk_snapshot in enumerate(
                [{"partial": True}, snapshot, None, None]
                if snapshot is not None
                else [None],
            )
        )
        result = model.invoke(
            model="test-model",
            credentials={},
            prompt_messages=[UserPromptMessage(content="hello")],
            stream=stream,
            callbacks=[callback],
        )
        if isinstance(result, LLMResult):
            assert result.message.opaque_body == snapshot
            assert type(result.message.opaque_body) is type(snapshot)
            if mixed_content and snapshot is not None:
                assert result.message.content == [
                    TextPromptMessageContent(data="answer"),
                    content_block,
                    TextPromptMessageContent(data="tail"),
                ]
                assert isinstance(result.message.content, list)
                assert result.message.content[1].opaque_body == snapshot
                assert type(result.message.content[1].opaque_body) is type(snapshot)
        else:
            chunks = list(result)
            assert chunks[-1].delta.message.opaque_body is None
            if mixed_content and snapshot is not None:
                assert [
                    chunk.delta.message.content for chunk in chunks
                ] == chunk_contents
                blocks = chunks[1].delta.message.content
                assert isinstance(blocks, list)
                assert blocks[0].opaque_body == snapshot
                assert type(blocks[0].opaque_body) is type(snapshot)

        assert callback.after_results[-1].message.opaque_body == snapshot
        assert type(callback.after_results[-1].message.opaque_body) is type(snapshot)
        if mixed_content and snapshot is not None:
            blocks = callback.after_results[-1].message.content
            assert blocks == [
                TextPromptMessageContent(data="answer"),
                content_block,
                TextPromptMessageContent(data="tail"),
            ]
            assert isinstance(blocks, list)
            assert blocks[1].opaque_body == snapshot
            assert type(blocks[1].opaque_body) is type(snapshot)


@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize("emit_chunk", [False, True])
def test_large_language_model_stream_failures_notify_callbacks(
    stream: bool, emit_chunk: bool
) -> None:
    provider = ProviderEntity(
        provider="test-provider",
        label=I18nObject(en_US="Test Provider"),
        supported_model_types=[ModelType.LLM],
        configurate_methods=[],
    )
    runtime = cast(
        "LLMModelRuntime",
        StreamingLLMRuntimeStub(
            [make_chunk(model="first-model", content="hi")] if emit_chunk else [],
            fail_after_chunks=True,
        ),
    )
    model = LargeLanguageModel(provider_schema=provider, model_runtime=runtime)
    callback = RecordingCallback()

    with pytest.raises(InvokeError, match="stream failed") as raised:
        list(
            model.invoke(
                model="fake-chat",
                credentials={},
                prompt_messages=(UserPromptMessage(content="hello"),),
                stream=stream,
                callbacks=[callback],
            )
        )

    assert callback.invoke_errors == [raised.value.__cause__]
    assert callback.after_results == []


def test_text_embedding_model_accepts_embedding_only_runtime_surface() -> None:
    provider = ProviderEntity(
        provider="test-provider",
        label=I18nObject(en_US="Test Provider"),
        supported_model_types=[ModelType.TEXT_EMBEDDING],
        configurate_methods=[],
    )
    runtime = EmbeddingRuntimeStub()
    model = TextEmbeddingModel(provider_schema=provider, model_runtime=runtime)

    assert model.get_num_tokens(
        model="embedding-model",
        credentials={},
        texts=["hello"],
    ) == [3]


def test_tts_model_accepts_tts_only_runtime_surface() -> None:
    provider = ProviderEntity(
        provider="test-provider",
        label=I18nObject(en_US="Test Provider"),
        supported_model_types=[ModelType.TTS],
        configurate_methods=[],
    )
    runtime = TTSRuntimeStub()
    model = TTSModel(provider_schema=provider, model_runtime=runtime)

    assert list(
        model.invoke(
            model="voice-model",
            credentials={},
            content_text="hello",
            voice="nova",
        ),
    ) == [TTSChunk(data=b"audio", mime_type="audio/wav")]
    assert TTSChunk(data=b"legacy", mime_type=None).mime_type is None
    assert model.get_tts_model_voices(
        model="voice-model",
        credentials={},
    ) == [{"name": "Nova", "value": "nova"}]


def test_moderation_model_accepts_moderation_only_runtime_surface() -> None:
    provider = ProviderEntity(
        provider="test-provider",
        label=I18nObject(en_US="Test Provider"),
        supported_model_types=[ModelType.MODERATION],
        configurate_methods=[],
    )
    runtime = ModerationRuntimeStub()
    model = ModerationModel(provider_schema=provider, model_runtime=runtime)

    assert (
        model.invoke(
            model="moderation-model",
            credentials={},
            text="hello",
        )
        is True
    )


def test_rerank_model_accepts_rerank_only_runtime_surface() -> None:
    provider = ProviderEntity(
        provider="test-provider",
        label=I18nObject(en_US="Test Provider"),
        supported_model_types=[ModelType.RERANK],
        configurate_methods=[],
    )
    runtime = RerankRuntimeStub()
    model = RerankModel(provider_schema=provider, model_runtime=runtime)

    result = model.invoke(
        model="rerank-model",
        credentials={},
        query="hello",
        docs=["doc-1"],
    )

    assert result.docs[0].text == "doc-1"


def test_speech_to_text_model_accepts_speech_only_runtime_surface() -> None:
    provider = ProviderEntity(
        provider="test-provider",
        label=I18nObject(en_US="Test Provider"),
        supported_model_types=[ModelType.SPEECH2TEXT],
        configurate_methods=[],
    )
    runtime = SpeechToTextRuntimeStub()
    model = Speech2TextModel(provider_schema=provider, model_runtime=runtime)

    assert (
        model.invoke(
            model="stt-model",
            credentials={},
            file=BytesIO(b"audio"),
        )
        == "transcript"
    )


class RequestMetadataRecorder(LLMRuntimeStub):
    def __init__(self) -> None:
        super().__init__()
        self.received_request_metadata: list[Mapping[str, object] | None] = []

    def invoke_llm(
        self,
        *,
        provider: str,
        model: str,
        credentials: dict[str, Any],
        model_parameters: dict[str, Any],
        prompt_messages: Sequence[PromptMessage],
        tools: list[PromptMessageTool] | None,
        stop: Sequence[str] | None,
        stream: bool,
        request_metadata: Mapping[str, object] | None = None,
    ) -> LLMResult | Generator[LLMResultChunk, None, None]:
        self.received_request_metadata.append(request_metadata)
        return super().invoke_llm(
            provider=provider,
            model=model,
            credentials=credentials,
            model_parameters=model_parameters,
            prompt_messages=prompt_messages,
            tools=tools,
            stop=stop,
            stream=stream,
            request_metadata=request_metadata,
        )


def test_large_language_model_forwards_request_metadata_to_runtime() -> None:
    provider = ProviderEntity(
        provider="test-provider",
        label=I18nObject(en_US="Test Provider"),
        supported_model_types=[ModelType.LLM],
        configurate_methods=[],
    )
    stub = RequestMetadataRecorder()
    model = LargeLanguageModel(
        provider_schema=provider,
        model_runtime=cast("LLMModelRuntime", stub),
    )

    model.invoke(
        model="fake-chat",
        credentials={},
        prompt_messages=[UserPromptMessage(content="hello")],
        stream=False,
        request_metadata={"app_id": "app-123"},
    )

    assert stub.received_request_metadata == [{"app_id": "app-123"}]


def test_large_language_model_defaults_request_metadata_to_none() -> None:
    provider = ProviderEntity(
        provider="test-provider",
        label=I18nObject(en_US="Test Provider"),
        supported_model_types=[ModelType.LLM],
        configurate_methods=[],
    )
    stub = RequestMetadataRecorder()
    model = LargeLanguageModel(
        provider_schema=provider,
        model_runtime=cast("LLMModelRuntime", stub),
    )

    model.invoke(
        model="fake-chat",
        credentials={},
        prompt_messages=[UserPromptMessage(content="hello")],
        stream=False,
    )

    assert stub.received_request_metadata == [None]


def test_request_metadata_is_keyword_only_on_public_model_surfaces() -> None:
    surfaces = (
        LargeLanguageModel.invoke,
        TextEmbeddingModel.invoke,
        RerankModel.invoke,
        RerankModel.invoke_multimodal_rerank,
        TTSModel.invoke,
        Speech2TextModel.invoke,
        ModerationModel.invoke,
    )

    for surface in surfaces:
        parameter = inspect.signature(surface).parameters["request_metadata"]
        assert parameter.kind is inspect.Parameter.KEYWORD_ONLY
