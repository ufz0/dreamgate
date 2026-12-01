// The provider translation layer: every request body the gateway forwards is shaped for the target it is
// being forwarded to, because "OpenAI-compatible" is not one dialect. A target that takes the full OpenAI
// request shape is sent what the client wrote, apart from the model the gateway resolves and the tool-call
// hygiene every target gets; a strict target is sent the subset its schema accepts. The capability table
// below is what says which is which, so a new incompatible field or a new strict target is a line here rather
// than a branch in the gateway.
use serde_json::{Value, json};

use crate::registry::Kind;

// What a target accepts. Every flag is a dialect difference the gateway has seen an upstream enforce; a flag
// left at the OpenAI value leaves that difference alone. Tool-call hygiene is not a flag, because it is safe for
// every target and a parser may refuse it anywhere.
#[derive(Clone, Copy, Debug)]
pub struct Capabilities {
    // The name of the provider the flags describe, for the debug log rather than for routing.
    pub provider: &'static str,
    // Whether the upstream knows the `developer` role. When it does not, that role is rewritten to `system`
    // at every index, because instruction messages are re-injected mid-thread and fail the same way there.
    pub accepts_developer: bool,
    // Whether a system message may appear after a user message. When it may not, every system message is
    // hoisted to the front and merged into one, because a strict template refuses to find one mid-thread.
    pub accepts_system_anywhere: bool,
    // Request or message fields the upstream does not know. These are removed rather than forwarded, and
    // adding the next one is a single entry in the list.
    pub rejects_fields: &'static [&'static str],
    // Whether `stream_options: {"include_usage": true}` is understood and answered with a usage chunk.
    pub accepts_stream_options: bool,
    // Whether `tool_choice: "required"` is understood; where it is not, it is degraded to `auto`.
    pub accepts_required_tool_choice: bool,
}

// The fields a strict OpenAI-shaped upstream has rejected. The list is deliberately a denylist rather than an
// allowlist: a plain OpenAI-compatible target should still be sent fields this gateway has never heard of,
// and only the target that says it is strict has them taken away.
const STRICT_REJECTED_FIELDS: &[&str] = &[
    "reasoning_effort",
    "thinking",
    "thinking_budget",
    "cache_control",
    "store",
    "metadata",
    "parallel_tool_calls",
    "stream_options",
];

// A content part's fields are its own shape; only a field that decorates the part rather than defining it is
// stripped from a part. A thinking block's `thinking` is its content, not a request option.
const PART_REJECTED_FIELDS: &[&str] = &["cache_control"];

pub const OPENAI: Capabilities = Capabilities {
    provider: "openai",
    accepts_developer: true,
    accepts_system_anywhere: true,
    rejects_fields: &[],
    accepts_stream_options: true,
    accepts_required_tool_choice: true,
};

// OpenCode Go speaks the OpenAI shape, including the fields the strict target refuses.
pub const OPENCODE_GO: Capabilities = Capabilities {
    provider: "opencode-go",
    ..OPENAI
};

// Mistral's API (and the FastAPI "vibe" endpoint in front of some deployments) validates the role against a
// strict `system|user|assistant|tool` union and its Jinja template refuses a system message that is not at the
// beginning. It also rejects the OpenAI extension fields below and does not report usage on a stream.
pub const MISTRAL: Capabilities = Capabilities {
    provider: "mistral",
    accepts_developer: false,
    accepts_system_anywhere: false,
    rejects_fields: STRICT_REJECTED_FIELDS,
    accepts_stream_options: false,
    accepts_required_tool_choice: false,
};

// The most conservative dialect there is: every role made a plain one, every system message made leading,
// every optional field removed. The recovery path uses it for its single retry, when the capability table said
// the target was permissive but the target disagreed.
pub const AGGRESSIVE: Capabilities = Capabilities {
    provider: "strict",
    ..MISTRAL
};

pub fn capabilities(kind: Kind) -> Capabilities {
    match kind {
        Kind::OpenAi => OPENAI,
        Kind::OpencodeGo => OPENCODE_GO,
        Kind::Mistral => MISTRAL,
    }
}

// What was changed and where. The message index is the one in the request as the client sent it, except for the
// tool-call entries, which name the assistant message whose calls were given results.
#[derive(Debug, PartialEq, Eq)]
pub enum Rewrite {
    Role {
        index: usize,
        to: &'static str,
    },
    SystemMoved {
        from: usize,
    },
    SystemMerged {
        count: usize,
    },
    SystemDropped {
        count: usize,
    },
    Dropped {
        field: &'static str,
        index: Option<usize>,
    },
    ToolContent {
        index: usize,
    },
    ToolChoice {
        to: &'static str,
    },
    ToolCalls {
        added: usize,
    },
    ToolOrder,
    StreamOptions,
}

pub struct Translated {
    pub payload: Value,
    pub rewrites: Vec<Rewrite>,
}

// The payload the target is sent, built from a copy: the caller's request stays exactly what it was, so a
// failover to a connection of a different dialect re-reads the original rather than the first target's rewrite.
pub fn translate(
    body: &Value,
    model: Option<&str>,
    wants_stream: bool,
    caps: Capabilities,
) -> Translated {
    let mut payload = body.clone();
    let mut rewrites = Vec::new();
    // When nothing names a model the body keeps what the client sent, so the upstream answers with its own
    // default rather than with a name nobody chose.
    if let Some(model) = model {
        payload["model"] = Value::String(model.to_string());
    }
    if wants_stream && caps.accepts_stream_options && payload.get("stream_options").is_none() {
        payload["stream_options"] = json!({ "include_usage": true });
        rewrites.push(Rewrite::StreamOptions);
    }
    // A field the target does not know is removed before anything else reads the body, so the message walk
    // below sees only fields that are going to be forwarded.
    for field in caps.rejects_fields {
        if let Some(target) = payload.as_object_mut()
            && target.remove(*field).is_some()
        {
            rewrites.push(Rewrite::Dropped { field, index: None });
        }
    }
    if payload.get("tool_choice").and_then(Value::as_str) == Some("required")
        && !caps.accepts_required_tool_choice
    {
        payload["tool_choice"] = json!("auto");
        rewrites.push(Rewrite::ToolChoice { to: "auto" });
    }
    let Some(messages) = payload.get_mut("messages").and_then(Value::as_array_mut) else {
        return Translated { payload, rewrites };
    };
    let mut messages = std::mem::take(messages);
    for (index, message) in messages.iter_mut().enumerate() {
        let Some(message) = message.as_object_mut() else {
            continue;
        };
        // Every message index, not only the first: a harness that re-injects its instruction message
        // mid-thread fails the strict enum at that index just as it fails at zero.
        if !caps.accepts_developer
            && message.get("role").and_then(Value::as_str) == Some("developer")
        {
            message.insert("role".to_string(), json!("system"));
            rewrites.push(Rewrite::Role {
                index,
                to: "system",
            });
        }
        for field in caps.rejects_fields {
            if message.remove(*field).is_some() {
                rewrites.push(Rewrite::Dropped {
                    field,
                    index: Some(index),
                });
            }
        }
        // `content: null` beside tool calls is refused by some parsers, so it becomes an empty string for every
        // target. It is recorded here, before the system messages are moved, so the index in the diff is the
        // one the client's request used.
        let carries_calls = message
            .get("tool_calls")
            .and_then(Value::as_array)
            .is_some_and(|calls| !calls.is_empty());
        if carries_calls && message.get("content") == Some(&Value::Null) {
            message.insert("content".to_string(), json!(""));
            rewrites.push(Rewrite::ToolContent { index });
        }
        let Some(parts) = message.get_mut("content").and_then(Value::as_array_mut) else {
            continue;
        };
        for part in parts {
            let Some(part) = part.as_object_mut() else {
                continue;
            };
            for field in PART_REJECTED_FIELDS {
                if caps.rejects_fields.contains(field) && part.remove(*field).is_some() {
                    rewrites.push(Rewrite::Dropped {
                        field,
                        index: Some(index),
                    });
                }
            }
        }
    }
    if !caps.accepts_system_anywhere {
        hoist_system(&mut messages, &mut rewrites);
    }
    let ordered = tool_call_order(messages, &mut rewrites);
    messages = ordered;
    payload["messages"] = Value::Array(messages);
    Translated { payload, rewrites }
}

// Collect every system message, in the order the client wrote them, and emit one at the front. Content that is
// text can be merged; a single system message keeps its content exactly as it was, because there is nothing to
// join it with and rewriting it would only risk changing a part the target does accept.
fn hoist_system(messages: &mut Vec<Value>, rewrites: &mut Vec<Rewrite>) {
    let indices: Vec<usize> = messages
        .iter()
        .enumerate()
        .filter(|(_, message)| message.get("role").and_then(Value::as_str) == Some("system"))
        .map(|(index, _)| index)
        .collect();
    match indices.as_slice() {
        [] | [0] => {}
        [from] => {
            let message = messages.remove(*from);
            messages.insert(0, message);
            rewrites.push(Rewrite::SystemMoved { from: *from });
        }
        _ => {
            let merged = merge_system(messages, &indices);
            for index in indices.iter().rev() {
                messages.remove(*index);
            }
            // A group of system messages whose contents are all empty says nothing, so no system message is
            // emitted for it rather than an empty one a strict template would refuse.
            match merged {
                Some(message) => {
                    messages.insert(0, message);
                    rewrites.push(Rewrite::SystemMerged {
                        count: indices.len(),
                    });
                }
                None => rewrites.push(Rewrite::SystemDropped {
                    count: indices.len(),
                }),
            }
        }
    }
}

// The one leading system message the merged ones become. Text is joined by a blank line as the specification
// says; a content part that is not text (an image, say) is kept as the part it is rather than dropped, because
// losing it would change what the model is asked. A message keeps its own content untouched when it is the only
// one, so this is only for two or more.
fn merge_system(messages: &[Value], indices: &[usize]) -> Option<Value> {
    let contents: Vec<&Value> = indices
        .iter()
        .map(|index| messages[*index].get("content").unwrap_or(&Value::Null))
        .collect();
    if contents
        .iter()
        .all(|content| matches!(content, Value::String(_) | Value::Null))
    {
        let pieces: Vec<&str> = contents
            .iter()
            .filter_map(|content| content.as_str())
            .filter(|text| !text.is_empty())
            .collect();
        if pieces.is_empty() {
            return None;
        }
        return Some(json!({ "role": "system", "content": pieces.join("\n\n") }));
    }
    // At least one content is a list of parts, so the merged content is a list too. Adjacent text is joined by a
    // blank line; a non-text part is kept in place between the text around it.
    let mut parts: Vec<Value> = Vec::new();
    let mut text: Vec<String> = Vec::new();
    let flush = |parts: &mut Vec<Value>, text: &mut Vec<String>| {
        if !text.is_empty() {
            parts.push(json!({ "type": "text", "text": text.join("\n\n") }));
            text.clear();
        }
    };
    for content in contents {
        match content {
            Value::String(piece) => {
                if !piece.is_empty() {
                    text.push(piece.clone());
                }
            }
            Value::Array(content_parts) => {
                for part in content_parts {
                    match part.get("type").and_then(Value::as_str) {
                        Some("text") => {
                            if let Some(piece) = part.get("text").and_then(Value::as_str)
                                && !piece.is_empty()
                            {
                                text.push(piece.to_string());
                            }
                        }
                        // A part with no type of its own is text when it carries text, and is kept as the part
                        // it is when it does not, because it is not this gateway's to drop.
                        None => match part.get("text").and_then(Value::as_str) {
                            Some(piece) if !piece.is_empty() => text.push(piece.to_string()),
                            _ => {
                                flush(&mut parts, &mut text);
                                parts.push(part.clone());
                            }
                        },
                        Some(_) => {
                            flush(&mut parts, &mut text);
                            parts.push(part.clone());
                        }
                    }
                }
            }
            _ => {}
        }
    }
    flush(&mut parts, &mut text);
    if parts.is_empty() {
        return None;
    }
    // When every part is text, the content is one string rather than a list of one: a strict template that
    // wants a string system message would refuse the array.
    if let [only] = parts.as_slice()
        && only.get("type").and_then(Value::as_str) == Some("text")
        && let Some(text) = only.get("text")
    {
        return Some(json!({ "role": "system", "content": text }));
    }
    Some(json!({ "role": "system", "content": parts }))
}

// An assistant message with tool calls has to be followed, in call order, by one tool message per call. The
// client normally sends exactly that; when it does not, the results are put in order and a call with no result
// is given an empty one, so a strict parser does not reject the request before the model is asked anything.
fn tool_call_order(messages: Vec<Value>, rewrites: &mut Vec<Rewrite>) -> Vec<Value> {
    let mut consumed = vec![false; messages.len()];
    let mut ordered: Vec<Value> = Vec::with_capacity(messages.len());
    let mut added = 0usize;
    for index in 0..messages.len() {
        if consumed[index] {
            continue;
        }
        let calls: Vec<String> = messages[index]
            .get("tool_calls")
            .and_then(Value::as_array)
            .map(|calls| {
                calls
                    .iter()
                    .filter_map(|call| call.get("id").and_then(Value::as_str).map(str::to_string))
                    .collect()
            })
            .unwrap_or_default();
        ordered.push(messages[index].clone());
        if calls.is_empty() {
            continue;
        }
        // A tool message is placed by the call it answers rather than by where it happened to be. A message
        // with no call to answer is left in place, because guessing which call it meant would be worse than
        // letting the upstream say so.
        for id in calls {
            let found = (index + 1..messages.len()).find(|candidate| {
                !consumed[*candidate]
                    && messages[*candidate].get("role").and_then(Value::as_str) == Some("tool")
                    && messages[*candidate]
                        .get("tool_call_id")
                        .and_then(Value::as_str)
                        == Some(id.as_str())
            });
            match found {
                Some(candidate) => {
                    consumed[candidate] = true;
                    ordered.push(messages[candidate].clone());
                }
                None => {
                    ordered.push(json!({ "role": "tool", "tool_call_id": id, "content": "" }));
                    added += 1;
                }
            }
        }
    }
    if ordered != messages {
        if added > 0 {
            rewrites.push(Rewrite::ToolCalls { added });
        }
        rewrites.push(Rewrite::ToolOrder);
    }
    ordered
}

// A compact account of the rewrite, for the debug log and for the error that says a target refused the
// normalised payload: what changed, and at which message index.
pub fn diff(rewrites: &[Rewrite]) -> String {
    let mut parts: Vec<String> = Vec::new();
    let roles: Vec<String> = rewrites
        .iter()
        .filter_map(|rewrite| match rewrite {
            Rewrite::Role { index, to } => Some(format!("{index}:developer->{to}")),
            _ => None,
        })
        .collect();
    if !roles.is_empty() {
        parts.push(format!("roles=[{}]", roles.join(", ")));
    }
    let moved: Vec<String> = rewrites
        .iter()
        .filter_map(|rewrite| match rewrite {
            Rewrite::SystemMoved { from } => Some(from.to_string()),
            _ => None,
        })
        .collect();
    if !moved.is_empty() {
        parts.push(format!("system_moved=[{}]", moved.join(", ")));
    }
    let merged: usize = rewrites
        .iter()
        .filter_map(|rewrite| match rewrite {
            Rewrite::SystemMerged { count } => Some(count),
            _ => None,
        })
        .sum();
    if merged > 0 {
        parts.push(format!("system_merged={merged}"));
    }
    let dropped_systems: usize = rewrites
        .iter()
        .filter_map(|rewrite| match rewrite {
            Rewrite::SystemDropped { count } => Some(count),
            _ => None,
        })
        .sum();
    if dropped_systems > 0 {
        parts.push(format!("system_dropped={dropped_systems}"));
    }
    let dropped: Vec<String> = rewrites
        .iter()
        .filter_map(|rewrite| match rewrite {
            Rewrite::Dropped { field, index } => Some(match index {
                Some(index) => format!("{field}@{index}"),
                None => (*field).to_string(),
            }),
            _ => None,
        })
        .collect();
    if !dropped.is_empty() {
        parts.push(format!("dropped=[{}]", dropped.join(", ")));
    }
    let null_content: Vec<String> = rewrites
        .iter()
        .filter_map(|rewrite| match rewrite {
            Rewrite::ToolContent { index } => Some(index.to_string()),
            _ => None,
        })
        .collect();
    if !null_content.is_empty() {
        parts.push(format!("tool_content=[{}]", null_content.join(", ")));
    }
    let added: usize = rewrites
        .iter()
        .filter_map(|rewrite| match rewrite {
            Rewrite::ToolCalls { added } => Some(added),
            _ => None,
        })
        .sum();
    let order = rewrites
        .iter()
        .any(|rewrite| matches!(rewrite, Rewrite::ToolOrder));
    if added > 0 || order {
        let mut note = String::from("tool_calls=");
        if added > 0 {
            note.push_str(&format!("+{added}"));
        }
        if order {
            note.push_str("ordered");
        }
        parts.push(note);
    }
    if rewrites
        .iter()
        .any(|rewrite| matches!(rewrite, Rewrite::StreamOptions))
    {
        parts.push(String::from("stream_options=+include_usage"));
    }
    if let Some(rewrite) = rewrites
        .iter()
        .find(|rewrite| matches!(rewrite, Rewrite::ToolChoice { .. }))
        && let Rewrite::ToolChoice { to } = rewrite
    {
        parts.push(format!("tool_choice=required->{to}"));
    }
    if parts.is_empty() {
        String::from("unchanged")
    } else {
        parts.join(" ")
    }
}

// One debug line per rewritten request, with the target provider and the diff, so a dialect bug can be found in
// the log rather than in a packet capture. Unchanged requests are not logged.
pub fn log(provider: &str, rewrites: &[Rewrite]) {
    if rewrites.is_empty() {
        return;
    }
    tracing::debug!(
        target: "dreamgate::dialect",
        provider,
        diff = %diff(rewrites),
        "rewrote the request for the target"
    );
}

// The recovery retry is the same request in the most conservative dialect, so its diff is logged against the
// provider of the connection that was actually asked, with the retry marked.
pub fn log_retry(provider: &str, rewrites: &[Rewrite]) {
    tracing::debug!(
        target: "dreamgate::dialect",
        provider,
        retry = "aggressive",
        diff = %diff(rewrites),
        "retried the request in the most conservative dialect"
    );
}

// Whether a refused request was refused because of a role its target does not know. Only this answer is worth
// one retry with the most conservative dialect: a request refused for another reason will be refused again.
pub fn is_role_enum_rejection(status: u16, body: &[u8]) -> bool {
    if status != 400 && status != 422 {
        return false;
    }
    let text = String::from_utf8_lossy(body).to_lowercase();
    const ROLE_HINTS: [&str; 12] = [
        "union_tag_invalid",
        "does not match any of the expected tags",
        "expected tags",
        "system|user|assistant|tool",
        "system, user, assistant, tool",
        // Pydantic's `Literal` validator words the same refusal differently, quoting each tag.
        "'system', 'user', 'assistant', 'tool'",
        "'system', 'user', 'assistant' or 'tool'",
        "input should be",
        "invalid role",
        "unknown role",
        "role must be one of",
        "role is not one of",
    ];
    const SYSTEM_HINTS: [&str; 3] = [
        "system message must be at the beginning",
        "system message must come first",
        "system prompt must be at the beginning",
    ];
    SYSTEM_HINTS.iter().any(|hint| text.contains(hint))
        || (text.contains("role") && ROLE_HINTS.iter().any(|hint| text.contains(hint)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn translate_for(caps: Capabilities, body: &Value) -> Translated {
        translate(body, None, false, caps)
    }

    // The caller's request is what a failover to another dialect re-reads, so a rewrite must never touch it.
    #[test]
    fn translating_leaves_the_callers_request_unchanged() {
        let body = json!({
            "messages": [
                { "role": "developer", "content": "be brief" },
                { "role": "user", "content": "hi" },
                { "role": "developer", "content": "and kind" }
            ],
            "reasoning_effort": "high",
            "tool_choice": "required"
        });
        let before = body.clone();
        let translated = translate_for(MISTRAL, &body);
        assert_ne!(translated.payload, before);
        assert_eq!(body, before);
    }

    #[test]
    fn a_developer_role_is_rewritten_at_every_index() {
        // A target that takes the role anywhere but not the developer alias, so the rewrite can be read at the
        // late index without hoisting having moved it to the front.
        let caps = Capabilities {
            accepts_developer: false,
            ..OPENAI
        };
        let body = json!({
            "messages": [
                { "role": "developer", "content": "first" },
                { "role": "user", "content": "hi" },
                { "role": "assistant", "content": "hello" },
                { "role": "user", "content": "again" },
                { "role": "developer", "content": "late" }
            ]
        });
        let translated = translate_for(caps, &body);
        let roles: Vec<&str> = translated.payload["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|message| message["role"].as_str().unwrap())
            .collect();
        assert_eq!(roles, ["system", "user", "assistant", "user", "system"]);
        assert!(
            diff(&translated.rewrites).contains("roles=[0:developer->system, 4:developer->system]")
        );
    }

    #[test]
    fn system_messages_around_a_user_turn_are_hoisted_and_merged() {
        let body = json!({
            "messages": [
                { "role": "developer", "content": "first" },
                { "role": "user", "content": "hi" },
                { "role": "system", "content": "second" }
            ]
        });
        let translated = translate_for(MISTRAL, &body);
        let messages = translated.payload["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 2, "the two instructions became one message");
        assert_eq!(messages[0]["role"], "system");
        assert_eq!(messages[0]["content"], "first\n\nsecond");
        assert_eq!(messages[1]["content"], "hi");
    }

    #[test]
    fn a_permissive_target_keeps_developer_and_mid_thread_system_messages() {
        let body = json!({
            "messages": [
                { "role": "user", "content": "hi" },
                { "role": "developer", "content": "late" }
            ],
            "reasoning_effort": "high",
            "stream_options": { "include_usage": true }
        });
        let translated = translate_for(OPENAI, &body);
        assert_eq!(translated.payload, body);
        assert!(translated.rewrites.is_empty());
    }

    #[test]
    fn stream_options_are_requested_only_where_they_are_understood() {
        let body = json!({ "messages": [{ "role": "user", "content": "hi" }], "stream": true });
        let permissive = translate(&body, None, true, OPENAI);
        assert_eq!(
            permissive.payload["stream_options"],
            json!({ "include_usage": true })
        );
        assert!(diff(&permissive.rewrites).contains("stream_options=+include_usage"));
        let strict = translate(&body, None, true, MISTRAL);
        assert!(strict.payload.get("stream_options").is_none());
        // A client's own value is left alone on a target that understands the field.
        let asked = json!({
            "messages": [{ "role": "user", "content": "hi" }],
            "stream": true,
            "stream_options": { "include_usage": false }
        });
        assert_eq!(
            translate(&asked, None, true, OPENAI).payload["stream_options"],
            json!({ "include_usage": false })
        );
    }

    #[test]
    fn a_strict_target_does_not_get_the_fields_it_refuses() {
        let body = json!({
            "messages": [
                { "role": "user", "content": [{ "type": "text", "text": "hi", "cache_control": { "type": "ephemeral" } }] }
            ],
            "reasoning_effort": "high",
            "thinking": { "type": "enabled" },
            "thinking_budget": 100,
            "store": false,
            "metadata": { "a": 1 },
            "parallel_tool_calls": true,
            "stream_options": { "include_usage": true }
        });
        let translated = translate_for(MISTRAL, &body);
        for field in STRICT_REJECTED_FIELDS {
            assert!(
                translated.payload.get(*field).is_none(),
                "{field} was forwarded"
            );
        }
        assert!(
            translated.payload["messages"][0]["content"][0]
                .get("cache_control")
                .is_none()
        );
    }

    #[test]
    fn tool_calls_are_given_empty_results_in_call_order() {
        let body = json!({
            "messages": [
                {
                    "role": "assistant",
                    "content": null,
                    "tool_calls": [
                        { "id": "call_1", "type": "function", "function": { "name": "a", "arguments": "{}" } },
                        { "id": "call_2", "type": "function", "function": { "name": "b", "arguments": "{}" } }
                    ]
                }
            ]
        });
        let translated = translate_for(MISTRAL, &body);
        let messages = translated.payload["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 3);
        assert_eq!(messages[0]["content"], "");
        assert_eq!(messages[1]["role"], "tool");
        assert_eq!(messages[1]["tool_call_id"], "call_1");
        assert_eq!(messages[2]["tool_call_id"], "call_2");
        assert!(diff(&translated.rewrites).contains("tool_content=[0]"));
        assert!(diff(&translated.rewrites).contains("tool_calls=+2"));
    }

    // Tool-call hygiene is not a strict-target rewrite: an upstream that takes the full shape still gets a
    // string beside tool calls and a result for every call, because a parser may refuse `null` anywhere.
    #[test]
    fn tool_call_hygiene_is_applied_to_a_permissive_target_too() {
        let body = json!({
            "messages": [
                {
                    "role": "assistant",
                    "content": null,
                    "tool_calls": [
                        { "id": "call_1", "type": "function", "function": { "name": "a", "arguments": "{}" } }
                    ]
                }
            ]
        });
        let translated = translate_for(OPENAI, &body);
        let messages = translated.payload["messages"].as_array().unwrap();
        assert_eq!(messages[0]["content"], "");
        assert_eq!(messages[1]["role"], "tool");
        assert_eq!(messages[1]["tool_call_id"], "call_1");
    }

    // A non-text part of a system message is not dropped when several are merged; the merged content keeps it
    // between the text around it. Empty instructions say nothing and are not given a message at all.
    #[test]
    fn merging_system_messages_keeps_non_text_parts_and_drops_empty_instructions() {
        let body = json!({
            "messages": [
                { "role": "system", "content": "first" },
                { "role": "user", "content": "hi" },
                { "role": "system", "content": [
                    { "type": "text", "text": "second" },
                    { "type": "image_url", "image_url": { "url": "https://example.test/a.png" } }
                ] }
            ]
        });
        let translated = translate_for(MISTRAL, &body);
        let messages = translated.payload["messages"].as_array().unwrap();
        assert_eq!(messages[0]["role"], "system");
        let parts = messages[0]["content"].as_array().unwrap();
        assert_eq!(parts[0]["text"], "first\n\nsecond");
        assert_eq!(parts[1]["type"], "image_url");
        assert_eq!(messages[1]["role"], "user");

        let empty = json!({
            "messages": [
                { "role": "system", "content": "" },
                { "role": "user", "content": "hi" },
                { "role": "system", "content": "" }
            ]
        });
        let translated = translate_for(MISTRAL, &empty);
        let messages = translated.payload["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 1, "an empty system message was not emitted");
        assert_eq!(messages[0]["role"], "user");
        assert!(diff(&translated.rewrites).contains("system_dropped=2"));

        // Text-only parts merge into one string, because a strict template that wants a string system message
        // would refuse a list of one.
        let text_only = json!({
            "messages": [
                { "role": "system", "content": [{ "type": "text", "text": "first" }] },
                { "role": "user", "content": "hi" },
                { "role": "system", "content": [{ "type": "text", "text": "second" }] }
            ]
        });
        let translated = translate_for(MISTRAL, &text_only);
        let messages = translated.payload["messages"].as_array().unwrap();
        assert_eq!(messages[0]["content"], "first\n\nsecond");
    }

    #[test]
    fn a_required_tool_choice_is_degraded_where_it_is_not_understood() {
        let body = json!({
            "messages": [{ "role": "user", "content": "hi" }],
            "tool_choice": "required"
        });
        assert_eq!(translate_for(MISTRAL, &body).payload["tool_choice"], "auto");
        assert_eq!(
            translate_for(OPENAI, &body).payload["tool_choice"],
            "required"
        );
    }

    #[test]
    fn a_role_enum_rejection_is_recognised() {
        let body = br#"{"detail":[{"type":"union_tag_invalid","loc":["body","messages",0,"role"],"msg":"Input tag 'developer' found using 'role' does not match any of the expected tags: 'system', 'user', 'assistant', 'tool'","input":"developer"}]}"#;
        assert!(is_role_enum_rejection(422, body));
        assert!(is_role_enum_rejection(
            400,
            br#"{"error":"System message must be at the beginning"}"#
        ));
        assert!(!is_role_enum_rejection(
            400,
            br#"{"error":"model not found"}"#
        ));
        assert!(!is_role_enum_rejection(500, br#"{"error":"role invalid"}"#));
        assert!(is_role_enum_rejection(
            422,
            br#"{"detail":[{"type":"literal_error","loc":["body","messages",0,"role"],"msg":"Input should be 'system', 'user', 'assistant' or 'tool'","input":"developer"}]}"#
        ));
    }
}
