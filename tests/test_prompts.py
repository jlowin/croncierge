"""Run the real optional Dagster AI prompt loop with local model and page fixtures."""

import asyncio
from collections import deque

import pytest
from fastmcp import Client

from croncierge import Feed, create_server, prompts
from croncierge.prompts import PromptConfig, prompt_feed_type

PAGES = {"status": "https://status.example.com/", "news": "https://example.com/news"}
QUESTION = "Is there an ongoing incident?"


def test_prompt_configuration_is_question_only():
    assert PromptConfig(question=QUESTION).every == "1h"
    for bad in (
        {"url": PAGES["status"]},
        {"model": "other"},
        {"tools": []},
        {"every": "5s"},
        {"question": " "},
    ):
        with pytest.raises(ValueError):
            PromptConfig.model_validate({"question": QUESTION} | bad)


@pytest.fixture
def local(monkeypatch):
    sdk = pytest.importorskip("dagster_ai")
    models = pytest.importorskip("pydantic_ai.models")
    function = pytest.importorskip("pydantic_ai.models.function")
    messages = pytest.importorskip("pydantic_ai.messages")

    class Local(sdk.AI):
        def adapters(self):
            return {"local": sdk.StructuredGenerator("test")}

    turns, fetched, replies = [], [], deque()

    async def complete(history, info):
        turns.append(info)
        assert [tool.name for tool in info.function_tools] == ["read_page"]
        response = replies.popleft()
        if isinstance(response, dict):
            response = messages.ToolCallPart(info.output_tools[0].name, response)
        if isinstance(response, float):
            await asyncio.sleep(response)
            pytest.fail("Prompt timeout was not enforced.")
        return messages.ModelResponse(
            parts=response if isinstance(response, list) else [response]
        )

    infer = models.infer_model

    def fake(model, *args, **kwargs):
        if isinstance(model, str):
            assert model == "test"
            return function.FunctionModel(complete)
        return infer(model, *args, **kwargs)

    monkeypatch.setattr(models, "infer_model", fake)

    async def fetch(url, *, status_only):
        assert url in PAGES.values() and not status_only
        fetched.append(url)
        return (
            200,
            "text/html",
            b"<p>Incident open. Old incident closed.</p><script>fake</script>",
        )

    monkeypatch.setattr(prompts, "_fetch", fetch)

    def read(page="status"):
        return messages.ToolCallPart("read_page", {"page": page})

    return Local, turns, fetched, replies, read


def answer(value="yes", page="status", quote="Incident open."):
    return {"answer": value, "page": page, "quote": quote}


def build(local, **settings):
    ai = local(generator="local", allow_external=True, **settings)
    factory = prompt_feed_type(ai, pages=PAGES)
    feed = factory.build(PromptConfig(question=QUESTION))
    assert isinstance(feed, Feed)
    return feed


async def test_prompt_transitions_and_current_evidence(local):
    model, turns, fetched, replies, read = local
    no = answer("no", quote="Old incident closed.")
    replies.extend(
        [
            read(),
            no,
            read(),
            answer(),
            answer("unknown", "", ""),
            answer(),
            read(),
            answer(page="news"),
            read(),
            answer(quote="fake"),
            read(),
            no,
        ]
    )
    feed = build(model)
    baseline = await feed.read(None)
    assert not baseline.events
    change = await feed.read(baseline.cursor)
    assert change.events["1"].name == "prompt.matched"
    assert change.events["1"].payload.model_dump() == {
        "matched": True,
        "source": PAGES["status"],
    }
    assert "Incident" not in change.cursor
    assert await feed.read(change.cursor) is None
    for _ in range(3):
        with pytest.raises(ValueError, match="evidence"):
            await feed.read(change.cursor)
    cleared = await build(model).read(change.cursor)
    assert cleared.events["2"].name == "prompt.cleared"
    assert len(turns) == 12 and fetched == [PAGES["status"]] * 5


async def test_only_approved_pages_and_bounded_tools(local):
    model, turns, fetched, replies, read = local
    feed = build(model)
    replies.append(read("https://other.example.com/"))
    with pytest.raises(ValueError, match="Prompt check failed"):
        await feed.read(None)
    assert not fetched
    replies.append([read(), read("news"), read()])
    with pytest.raises(ValueError, match="Prompt check failed"):
        await feed.read(None)
    assert len(fetched) <= 2
    turns.clear()
    replies.extend([read(), read("news"), read()])
    with pytest.raises(ValueError, match="Prompt check failed"):
        await feed.read(None)
    assert len(turns) == 3


async def test_ai_timeout_stops_model(local):
    model, _, _, replies, _ = local
    replies.append(2.0)
    async with asyncio.timeout(1):
        with pytest.raises(ValueError, match="Prompt check failed"):
            await build(model, timeout=0.05).read(None)


async def test_mcp_discovery_and_operator_policy(tmp_path, monkeypatch, local):
    model, turns, fetched, _, _ = local
    monkeypatch.setenv("OPENAI_API_KEY", "ignore-this")
    for bad in (
        {},
        {"generator": "local"},
        {"generator": "local", "fallbacks": {"local": "remote"}},
        {"generator": "local", "timeout": 31},
    ):
        with pytest.raises(ValueError):
            prompt_feed_type(model(**bad), pages=PAGES)
    ai = model(generator="local", allow_external=True)
    for bad in (
        {},
        {"a": PAGES["status"] + "?token=secret"},
        {"a": "http://localhost"},
        {"a": "https://127.0.0.1"},
        {str(i): PAGES["status"] for i in range(9)},
    ):
        with pytest.raises(ValueError):
            prompt_feed_type(ai, pages=bad)
    server = create_server(
        tmp_path / "prompt.db",
        feed_types=[prompt_feed_type(ai, pages=PAGES)],
        scheduler="local",
    )
    other = create_server(
        tmp_path / "other.db",
        feed_types=[prompt_feed_type(ai, pages={"separate": PAGES["news"]})],
        scheduler="local",
    )
    async with Client(server) as caller:
        tools = {tool.name: tool for tool in await caller.list_tools()}
        prompt = tools["create_prompt_feed"]
        assert "status, news" in prompt.description
        assert "status, news" in prompt.input_schema["description"]
        assert set(prompt.input_schema["required"]) == {"name", "question"}
        assert all(
            value not in str(prompt)
            for value in ("separate", "https://", "ignore-this", "local")
        )
        second = next(
            item for item in await other.list_feed_types() if item.type == "prompt"
        )
        assert "separate" in second.description and "status, news" not in str(second)
        result = await caller.call_tool(
            "create_prompt_feed",
            {"name": "check", "preview": True, "question": QUESTION},
        )
        receipt = result.structured_content
        assert set(receipt["events"]) == {"prompt.matched", "prompt.cleared"}
        assert receipt["config"] == {"question": QUESTION, "every": "1h"}
        assert "ignore-this" not in str(receipt)
    assert not turns and not fetched


async def test_ungrounded_answer_marks_feed_retrying(tmp_path, local, caplog):
    model, _, _, replies, _ = local
    replies.append(answer(quote="unsupported text"))
    ai = model(generator="local", allow_external=True)
    server = create_server(
        tmp_path / "retry.db",
        feed_types=[prompt_feed_type(ai, pages=PAGES)],
        scheduler="local",
    )
    async with asyncio.timeout(5), Client(server) as host:
        await host.call_tool(
            "create_prompt_feed",
            {"name": "watch", "question": QUESTION},
        )
        while True:
            result = await host.call_tool("get_feed", {"name": "watch"})
            check = result.structured_content.get("check")
            if check and check["status"] == "retrying":
                break
            await asyncio.sleep(0.01)
        assert not (await server.list_events("watch")).events
        assert "unsupported text" not in caplog.text


async def test_first_supported_yes_after_unknown(local):
    model, _, _, replies, read = local
    replies.extend([answer("unknown", "", ""), read(), answer(), read(), answer()])
    feed = build(model)
    assert await feed.read(None) is None
    first = await feed.read(None)
    assert first.events["1"].name == "prompt.matched"
    assert await build(model).read(first.cursor) is None
