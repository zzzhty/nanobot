from nanobot.agent.context_governance import ContextGovernor


def _assistant_tool_call(call_id: str) -> dict:
    return {
        "role": "assistant",
        "content": "",
        "tool_calls": [{
            "id": call_id,
            "type": "function",
            "function": {"name": "exec", "arguments": "{}"},
        }],
    }


def test_drop_orphan_tool_results_drops_missing_tool_call_id() -> None:
    messages = [
        _assistant_tool_call("call_1"),
        {"role": "tool", "name": "exec", "content": "missing id"},
        {"role": "tool", "tool_call_id": "call_1", "name": "exec", "content": "ok"},
    ]

    result = ContextGovernor.drop_orphan_tool_results(messages)

    assert [m.get("tool_call_id") for m in result if m.get("role") == "tool"] == ["call_1"]


def test_drop_orphan_tool_results_drops_duplicate_tool_result() -> None:
    messages = [
        _assistant_tool_call("call_1"),
        {"role": "tool", "tool_call_id": "call_1", "name": "exec", "content": "first"},
        {"role": "tool", "tool_call_id": "call_1", "name": "exec", "content": "duplicate"},
    ]

    result = ContextGovernor.drop_orphan_tool_results(messages)

    tool_results = [m for m in result if m.get("role") == "tool"]
    assert len(tool_results) == 1
    assert tool_results[0]["content"] == "first"


def _image_tool(call_id: str, path: str) -> dict:
    return {
        "role": "tool",
        "tool_call_id": call_id,
        "name": "read_file",
        "content": [
            {
                "type": "image_url",
                "image_url": {"url": "data:image/png;base64,AAAA"},
                "_meta": {"path": path},
            },
            {"type": "text", "text": f"(Image file: {path})"},
        ],
    }


def test_accepted_tool_images_become_paths_without_mutating_input() -> None:
    first = _image_tool("call_1", "/plans/first.png")
    second = _image_tool("call_2", "/plans/second.png")
    user_image = {
        "role": "user",
        "content": [{
            "type": "image_url",
            "image_url": {"url": "data:image/png;base64,BBBB"},
        }],
    }
    messages = [user_image, _assistant_tool_call("call_1"), first, _assistant_tool_call("call_2"), second]

    result = ContextGovernor._accepted_history(messages, retire_tool_images=True)

    assert result[0] == user_image
    assert result[2]["content"][0] == {"type": "text", "text": "[image: /plans/first.png]"}
    assert result[2]["content"][1]["text"] == "(Image file: /plans/first.png)"
    assert result[4]["content"][0] == {"type": "text", "text": "[image: /plans/second.png]"}
    assert first["content"][0]["type"] == second["content"][0]["type"] == "image_url"
