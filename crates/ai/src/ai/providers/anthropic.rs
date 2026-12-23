//! Anthropic Messages API text provider (`/v1/messages`).

use std::collections::{BTreeMap, HashSet};

use futures_util::StreamExt;
use serde_json::{Map, Value, json};

use super::{map_http_error, map_laravel_cloud_http_error};
use crate::ai::config::Anthropic;
use crate::ai::error::{InsufficientCredits, Overloaded, ProviderError, RateLimited};
use crate::ai::message::{
    AttachmentSource, Citation, ContentPart, FinishReason, Message, ReasoningEffort, ReplayBlock, Role, Usage,
};
use crate::ai::provider::TextProvider;
use crate::ai::step::{ResponseFormat, StepEvent, StepRequest, StepResponse, StepStream};
use crate::ai::tool::{ProviderTool, ToolCall, ToolChoice, ToolDefinition};
use crate::http::client;
use crate::{Error, Result};

pub(crate) struct AnthropicProvider {
    name: String,
    config: Anthropic,
    use_bearer_auth: bool,
    anthropic_beta: Option<String>,
    extra_headers: BTreeMap<String, String>,
    laravel_cloud_errors: bool,
}

impl AnthropicProvider {
    pub(crate) fn new(name: &str, config: Anthropic) -> Self {
        Self {
            name: name.to_owned(),
            config,
            use_bearer_auth: false,
            anthropic_beta: None,
            extra_headers: BTreeMap::new(),
            laravel_cloud_errors: false,
        }
    }

    pub(crate) fn for_laravel_cloud(
        name: &str,
        config: Anthropic,
        anthropic_beta: Option<String>,
        extra_headers: BTreeMap<String, String>,
    ) -> Self {
        Self {
            name: name.to_owned(),
            config,
            use_bearer_auth: true,
            anthropic_beta,
            extra_headers,
            laravel_cloud_errors: true,
        }
    }

    fn api_key(&self) -> Result<&str> {
        let env_name = if self.laravel_cloud_errors {
            "LARAVEL_CLOUD_MODEL_GATEWAY_API_KEY"
        } else {
            "ANTHROPIC_API_KEY"
        };
        self.config
            .api_key
            .as_deref()
            .filter(|k| !k.is_empty())
            .ok_or_else(|| Error::msg(format!("AI provider `{}` has no `{env_name}` configured", self.name)))
    }

    fn map_error(&self, response: &client::Response) -> Error {
        if self.laravel_cloud_errors {
            map_laravel_cloud_http_error(&self.name, response)
        } else {
            map_http_error(&self.name, response)
        }
    }

    fn endpoint(&self) -> String {
        format!("{}/messages", self.config.base_url.trim_end_matches('/'))
    }

    fn build_body(&self, request: &StepRequest, stream: bool) -> Value {
        let mut body = Map::new();
        body.insert("model".into(), json!(request.model));
        body.insert("max_tokens".into(), json!(request.max_tokens.unwrap_or(4096)));
        body.insert("stream".into(), json!(stream));

        if let Some(instructions) = &request.instructions
            && !instructions.is_empty()
        {
            if request.cache_instructions {
                body.insert(
                    "system".into(),
                    json!([{
                        "type": "text",
                        "text": instructions,
                        "cache_control": { "type": "ephemeral" }
                    }]),
                );
            } else {
                body.insert("system".into(), json!(instructions));
            }
        }

        body.insert(
            "messages".into(),
            Value::Array(encode_messages(&self.name, &request.messages)),
        );

        let mut output_config = Map::new();
        let mut thinking_enabled = false;

        if let Some((thinking, effort)) = encode_reasoning(&request.model, request.reasoning) {
            thinking_enabled = true;
            if request.max_tokens.is_none()
                && let Some(budget) = thinking.get("budget_tokens").and_then(Value::as_u64)
            {
                let required = budget.saturating_add(4096);
                let current = body.get("max_tokens").and_then(Value::as_u64).unwrap_or(4096);
                if current < required {
                    body.insert("max_tokens".into(), json!(required));
                }
            }
            body.insert("thinking".into(), thinking);
            if let Some(effort) = effort {
                output_config.insert("effort".into(), json!(effort));
            }
        }

        if supports_sampling_params(&request.model, thinking_enabled) {
            if let Some(temp) = request.temperature {
                body.insert("temperature".into(), json!(temp));
            }
            if let Some(top_p) = request.top_p {
                body.insert("top_p".into(), json!(top_p));
            }
        }
        if !request.stop_sequences.is_empty() {
            body.insert("stop_sequences".into(), json!(request.stop_sequences));
        }

        // Anthropic's Claude 5.x models return empty responses when given `tools` alongside
        // `tool_choice: {"type": "none"}`. Omit both when history has no prior tool blocks;
        // keep them only when replaying prior tool turns where Anthropic requires tool schemas.
        let omit_tools_for_none =
            matches!(request.tool_choice, Some(ToolChoice::None)) && !history_has_tool_blocks(&request.messages);

        if !omit_tools_for_none {
            if !request.tools.is_empty() {
                let mut tools = encode_tools(&request.tools);
                if request.cache_tool_definitions
                    && let Some(Value::Object(last)) = tools.last_mut()
                {
                    last.insert("cache_control".into(), json!({ "type": "ephemeral" }));
                }
                if !tools.is_empty() {
                    body.insert("tools".into(), Value::Array(tools));
                }
            }

            if let Some(choice) = &request.tool_choice {
                body.insert("tool_choice".into(), encode_tool_choice(choice));
            }
        }

        if let ResponseFormat::JsonSchema { schema, .. } = &request.response_format {
            output_config.insert(
                "format".into(),
                json!({
                    "type": "json_schema",
                    "schema": normalize_anthropic_schema(schema),
                }),
            );
        }

        if !output_config.is_empty() {
            body.insert("output_config".into(), Value::Object(output_config));
        }

        if let Some(extra) = request.provider_options.for_provider("anthropic") {
            for (key, value) in extra {
                body.insert(key.clone(), value.clone());
            }
        }

        Value::Object(body)
    }

    fn prepare_http(&self, request: &StepRequest, body: Value) -> Result<client::PendingRequest> {
        let key = self.api_key()?;
        let mut req = client::post(self.endpoint()).header("anthropic-version", &self.config.version);
        req = if self.use_bearer_auth {
            req.token(key)
        } else {
            req.header("x-api-key", key)
        };
        if let Some(beta) = &self.anthropic_beta {
            req = req.header("anthropic-beta", beta);
        }
        for (name, value) in &self.extra_headers {
            req = req.header(name, value);
        }
        req = req.json(body);
        if let Some(timeout) = request.timeout {
            req = req.total_timeout(timeout);
        }
        Ok(req)
    }
}

impl TextProvider for AnthropicProvider {
    async fn stream_step(&self, request: &StepRequest) -> Result<StepStream> {
        let body = self.build_body(request, true);
        let pending = self.prepare_http(request, body)?;
        let streamed = pending.stream().await?;

        if !streamed.successful() {
            let full = streamed.into_response().await?;
            return Err(self.map_error(&full));
        }

        let sse = streamed.events();

        let out = futures_util::stream::unfold(
            (
                sse,
                AnthropicStreamState::new(self.name.clone(), request.model.clone()),
                Vec::<Result<StepEvent>>::new(),
                false,
            ),
            |(mut sse, mut state, mut pending_events, done)| async move {
                loop {
                    if !pending_events.is_empty() {
                        let next = pending_events.remove(0);
                        return Some((next, (sse, state, pending_events, done)));
                    }
                    if done {
                        return None;
                    }
                    match sse.next().await {
                        Some(Ok(event)) => {
                            let data = event.data().trim();
                            if data.is_empty() {
                                continue;
                            }
                            match serde_json::from_str::<Value>(data) {
                                Ok(payload) => {
                                    if let Err(err) = state.handle_event(&payload, &mut pending_events) {
                                        pending_events.push(Err(err));
                                        return Some((pending_events.remove(0), (sse, state, pending_events, true)));
                                    }
                                }
                                Err(error) => {
                                    return Some((
                                        Err(Error::from(ProviderError::new(
                                            &state.provider,
                                            None,
                                            format!("invalid Anthropic SSE JSON: {error}"),
                                            false,
                                        ))),
                                        (sse, state, pending_events, true),
                                    ));
                                }
                            }
                        }
                        Some(Err(error)) => {
                            return Some((Err(error.into()), (sse, state, pending_events, true)));
                        }
                        None => {
                            if !state.finished {
                                state.emit_finish(&mut pending_events);
                                if !pending_events.is_empty() {
                                    let next = pending_events.remove(0);
                                    return Some((next, (sse, state, pending_events, true)));
                                }
                            }
                            return None;
                        }
                    }
                }
            },
        );

        Ok(Box::pin(out))
    }

    async fn generate_step(&self, request: &StepRequest) -> Result<StepResponse> {
        let body = self.build_body(request, false);
        let response = self.prepare_http(request, body)?.await?;
        if !response.successful() {
            return Err(self.map_error(&response));
        }

        let payload: Value = response.json()?;
        Ok(parse_response(&self.name, &request.model, &payload))
    }
}

struct AnthropicStreamState {
    provider: String,
    model: String,
    response_id: Option<String>,
    text: String,
    reasoning: String,
    tool_calls: Vec<ToolCall>,
    citations: Vec<Citation>,
    seen_citation_urls: HashSet<String>,
    replay_blocks: Vec<ReplayBlock>,
    raw_usage: Map<String, Value>,
    finish_reason: FinishReason,
    raw_finish_reason: Option<String>,
    blocks: BTreeMap<usize, BlockTracker>,
    finished: bool,
}

enum BlockTracker {
    Text {
        id: String,
    },
    Thinking {
        id: String,
        text: String,
        signature: String,
    },
    ToolUse {
        id: String,
        name: String,
        json_buf: String,
    },
    Other,
}

impl AnthropicStreamState {
    fn new(provider: String, model: String) -> Self {
        Self {
            provider,
            model,
            response_id: None,
            text: String::new(),
            reasoning: String::new(),
            tool_calls: Vec::new(),
            citations: Vec::new(),
            seen_citation_urls: HashSet::new(),
            replay_blocks: Vec::new(),
            raw_usage: Map::new(),
            finish_reason: FinishReason::Stop,
            raw_finish_reason: None,
            blocks: BTreeMap::new(),
            finished: false,
        }
    }

    fn handle_event(&mut self, payload: &Value, out: &mut Vec<Result<StepEvent>>) -> Result<()> {
        let kind = payload.get("type").and_then(Value::as_str).unwrap_or_default();
        match kind {
            "message_start" => {
                if let Some(message) = payload.get("message") {
                    if let Some(id) = message.get("id").and_then(Value::as_str) {
                        self.response_id = Some(id.to_owned());
                    }
                    if let Some(model) = message.get("model").and_then(Value::as_str) {
                        self.model = model.to_owned();
                    }
                    if let Some(usage) = message.get("usage") {
                        merge_anthropic_usage(&mut self.raw_usage, usage);
                        if !self.raw_usage.is_empty() {
                            out.push(Ok(StepEvent::Usage(parse_anthropic_usage(&self.raw_usage))));
                        }
                    }
                }
            }
            "content_block_start" => {
                let index = payload.get("index").and_then(Value::as_u64).unwrap_or(0) as usize;
                let block = payload.get("content_block").unwrap_or(&Value::Null);
                let block_type = block.get("type").and_then(Value::as_str).unwrap_or_default();
                match block_type {
                    "text" => {
                        let id = format!("text_{index}");
                        out.push(Ok(StepEvent::TextStart { id: id.clone() }));
                        self.blocks.insert(index, BlockTracker::Text { id });
                    }
                    "thinking" => {
                        let id = format!("thinking_{index}");
                        out.push(Ok(StepEvent::ReasoningStart { id: id.clone() }));
                        self.blocks.insert(
                            index,
                            BlockTracker::Thinking {
                                id,
                                text: String::new(),
                                signature: String::new(),
                            },
                        );
                    }
                    "tool_use" => {
                        let id = block.get("id").and_then(Value::as_str).unwrap_or_default().to_owned();
                        let name = block.get("name").and_then(Value::as_str).unwrap_or_default().to_owned();
                        out.push(Ok(StepEvent::ToolInputStart {
                            id: id.clone(),
                            tool_name: name.clone(),
                        }));
                        self.blocks.insert(
                            index,
                            BlockTracker::ToolUse {
                                id,
                                name,
                                json_buf: String::new(),
                            },
                        );
                    }
                    "redacted_thinking" => {
                        self.replay_blocks.push(ReplayBlock::new(block.clone()));
                        self.blocks.insert(index, BlockTracker::Other);
                    }
                    _ => {
                        self.blocks.insert(index, BlockTracker::Other);
                    }
                }
            }
            "content_block_delta" => {
                let index = payload.get("index").and_then(Value::as_u64).unwrap_or(0) as usize;
                let delta = payload.get("delta").unwrap_or(&Value::Null);
                let delta_type = delta.get("type").and_then(Value::as_str).unwrap_or_default();
                match (self.blocks.get_mut(&index), delta_type) {
                    (Some(BlockTracker::Text { id }), "text_delta") => {
                        let piece = delta.get("text").and_then(Value::as_str).unwrap_or_default();
                        self.text.push_str(piece);
                        out.push(Ok(StepEvent::TextDelta {
                            id: id.clone(),
                            delta: piece.to_owned(),
                        }));
                    }
                    (Some(BlockTracker::Thinking { id, text, .. }), "thinking_delta") => {
                        let piece = delta.get("thinking").and_then(Value::as_str).unwrap_or_default();
                        text.push_str(piece);
                        self.reasoning.push_str(piece);
                        out.push(Ok(StepEvent::ReasoningDelta {
                            id: id.clone(),
                            delta: piece.to_owned(),
                        }));
                    }
                    (Some(BlockTracker::Thinking { signature, .. }), "signature_delta") => {
                        let sig = delta.get("signature").and_then(Value::as_str).unwrap_or_default();
                        signature.push_str(sig);
                    }
                    (Some(BlockTracker::ToolUse { id, json_buf, .. }), "input_json_delta") => {
                        let piece = delta.get("partial_json").and_then(Value::as_str).unwrap_or_default();
                        json_buf.push_str(piece);
                        out.push(Ok(StepEvent::ToolInputDelta {
                            id: id.clone(),
                            delta: piece.to_owned(),
                        }));
                    }
                    (_, "citations_delta") => {
                        if let Some(citation) = parse_citation(delta.get("citation"))
                            && !citation.url.is_empty()
                            && self.seen_citation_urls.insert(citation.url.clone())
                        {
                            self.citations.push(citation.clone());
                            out.push(Ok(StepEvent::Citation(citation)));
                        }
                    }
                    _ => {}
                }
            }
            "content_block_stop" => {
                let index = payload.get("index").and_then(Value::as_u64).unwrap_or(0) as usize;
                if let Some(block) = self.blocks.remove(&index) {
                    match block {
                        BlockTracker::Text { id } => out.push(Ok(StepEvent::TextEnd { id })),
                        BlockTracker::Thinking { id, text, signature } => {
                            if !signature.is_empty() {
                                self.replay_blocks.push(ReplayBlock::new(json!({
                                    "type": "thinking",
                                    "thinking": text,
                                    "signature": signature,
                                })));
                            }
                            out.push(Ok(StepEvent::ReasoningEnd { id }));
                        }
                        BlockTracker::ToolUse { id, name, json_buf } => {
                            let arguments: Value = if json_buf.trim().is_empty() {
                                json!({})
                            } else {
                                serde_json::from_str(&json_buf).unwrap_or_else(|_| Value::String(json_buf))
                            };
                            let call = ToolCall {
                                id,
                                name,
                                arguments,
                                result_id: None,
                            };
                            self.tool_calls.push(call.clone());
                            out.push(Ok(StepEvent::ToolCall(call)));
                        }
                        BlockTracker::Other => {}
                    }
                }
            }
            "message_delta" => {
                if let Some(reason) = payload.pointer("/delta/stop_reason").and_then(Value::as_str) {
                    self.raw_finish_reason = Some(reason.to_owned());
                    self.finish_reason = map_anthropic_stop_reason(reason);
                }
                if let Some(usage) = payload.get("usage") {
                    merge_anthropic_usage(&mut self.raw_usage, usage);
                    if !self.raw_usage.is_empty() {
                        out.push(Ok(StepEvent::Usage(parse_anthropic_usage(&self.raw_usage))));
                    }
                }
            }
            "message_stop" => {
                self.emit_finish(out);
            }
            "error" => {
                let message = payload
                    .pointer("/error/message")
                    .and_then(Value::as_str)
                    .unwrap_or("Anthropic stream error");
                let error_type = payload
                    .pointer("/error/type")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                return Err(map_anthropic_stream_error(&self.provider, error_type, message));
            }
            _ => {}
        }
        Ok(())
    }

    fn emit_finish(&mut self, out: &mut Vec<Result<StepEvent>>) {
        if self.finished {
            return;
        }
        self.finished = true;
        out.push(Ok(StepEvent::Finish(StepResponse {
            text: std::mem::take(&mut self.text),
            reasoning: std::mem::take(&mut self.reasoning),
            tool_calls: std::mem::take(&mut self.tool_calls),
            finish_reason: self.finish_reason,
            raw_finish_reason: self.raw_finish_reason.take(),
            usage: parse_anthropic_usage(&self.raw_usage),
            provider: self.provider.clone(),
            model: self.model.clone(),
            response_id: self.response_id.take(),
            continuation_token: None,
            replay_blocks: std::mem::take(&mut self.replay_blocks),
            citations: std::mem::take(&mut self.citations),
        })));
    }
}

fn parse_response(provider: &str, fallback_model: &str, payload: &Value) -> StepResponse {
    let mut text = String::new();
    let mut reasoning = String::new();
    let mut tool_calls = Vec::new();
    let mut replay_blocks = Vec::new();
    let mut citations = Vec::new();
    let mut seen_citation_urls = HashSet::new();

    if let Some(blocks) = payload.get("content").and_then(Value::as_array) {
        for block in blocks {
            match block.get("type").and_then(Value::as_str).unwrap_or_default() {
                "text" => {
                    if let Some(t) = block.get("text").and_then(Value::as_str) {
                        text.push_str(t);
                    }
                    if let Some(cits) = block.get("citations").and_then(Value::as_array) {
                        for cit in cits {
                            if let Some(parsed) = parse_citation(Some(cit))
                                && !parsed.url.is_empty()
                                && seen_citation_urls.insert(parsed.url.clone())
                            {
                                citations.push(parsed);
                            }
                        }
                    }
                }
                "thinking" => {
                    if let Some(t) = block.get("thinking").and_then(Value::as_str) {
                        reasoning.push_str(t);
                    }
                    if block.get("signature").and_then(Value::as_str).is_some() {
                        replay_blocks.push(ReplayBlock::new(block.clone()));
                    }
                }
                "redacted_thinking" => {
                    replay_blocks.push(ReplayBlock::new(block.clone()));
                }
                "tool_use" => {
                    let id = block.get("id").and_then(Value::as_str).unwrap_or_default().to_owned();
                    let name = block.get("name").and_then(Value::as_str).unwrap_or_default().to_owned();
                    let arguments = block.get("input").cloned().unwrap_or_else(|| json!({}));
                    tool_calls.push(ToolCall {
                        id,
                        name,
                        arguments,
                        result_id: None,
                    });
                }
                _ => {}
            }
        }
    }

    let usage = payload
        .get("usage")
        .and_then(Value::as_object)
        .map(parse_anthropic_usage)
        .unwrap_or_default();

    let raw_finish_reason = payload.get("stop_reason").and_then(Value::as_str).map(str::to_owned);
    let finish_reason = raw_finish_reason
        .as_deref()
        .map(map_anthropic_stop_reason)
        .unwrap_or(FinishReason::Stop);

    StepResponse {
        text,
        reasoning,
        tool_calls,
        finish_reason,
        raw_finish_reason,
        usage,
        provider: provider.to_owned(),
        model: payload
            .get("model")
            .and_then(Value::as_str)
            .unwrap_or(fallback_model)
            .to_owned(),
        response_id: payload.get("id").and_then(Value::as_str).map(str::to_owned),
        continuation_token: None,
        replay_blocks,
        citations,
    }
}

fn encode_messages(provider: &str, messages: &[Message]) -> Vec<Value> {
    let mut encoded = Vec::new();
    for message in messages {
        match message.role {
            Role::System => {}
            Role::User => {
                let mut blocks = Vec::new();
                for part in &message.content {
                    match part {
                        ContentPart::Text { text } if !text.is_empty() => {
                            blocks.push(json!({ "type": "text", "text": text }));
                        }
                        ContentPart::Attachment(attachment) => {
                            let block_type = if attachment.is_image() { "image" } else { "document" };
                            let source = match &attachment.source {
                                AttachmentSource::Base64 { data } => json!({
                                    "type": "base64",
                                    "media_type": attachment.media_type,
                                    "data": data,
                                }),
                                AttachmentSource::Url { url } => json!({
                                    "type": "url",
                                    "url": url,
                                }),
                                AttachmentSource::Path { .. }
                                | AttachmentSource::Storage { .. }
                                | AttachmentSource::Upload { .. } => {
                                    unreachable!("attachments are resolved before provider dispatch")
                                }
                            };
                            blocks.push(json!({ "type": block_type, "source": source }));
                        }
                        _ => {}
                    }
                }
                if !blocks.is_empty() {
                    encoded.push(json!({ "role": "user", "content": blocks }));
                }
            }
            Role::Assistant => {
                let mut blocks = Vec::new();
                if message.replay_provider.as_deref().is_none_or(|p| p == provider) {
                    for replay in &message.replay_blocks {
                        blocks.push(replay.data.clone());
                    }
                }
                for part in &message.content {
                    match part {
                        ContentPart::Text { text } if !text.is_empty() => {
                            blocks.push(json!({ "type": "text", "text": text }));
                        }
                        ContentPart::ToolCall(call) => {
                            blocks.push(json!({
                                "type": "tool_use",
                                "id": call.id,
                                "name": call.name,
                                "input": call.arguments,
                            }));
                        }
                        _ => {}
                    }
                }
                if !blocks.is_empty() {
                    encoded.push(json!({ "role": "assistant", "content": blocks }));
                }
            }
            Role::Tool => {
                let mut blocks = Vec::new();
                for part in &message.content {
                    if let ContentPart::ToolResult(result) = part {
                        let mut block = Map::new();
                        block.insert("type".into(), json!("tool_result"));
                        block.insert("tool_use_id".into(), json!(result.id));
                        block.insert("content".into(), json!(result.output.as_text()));
                        if result.failed || result.denied {
                            block.insert("is_error".into(), json!(true));
                        }
                        blocks.push(Value::Object(block));
                    }
                }
                if !blocks.is_empty() {
                    encoded.push(json!({ "role": "user", "content": blocks }));
                }
            }
        }
    }
    encoded
}

fn encode_tools(tools: &[ToolDefinition]) -> Vec<Value> {
    let mut encoded = Vec::new();
    for tool in tools {
        match tool {
            ToolDefinition::Function {
                name,
                description,
                parameters,
                strict,
            } => {
                let mut map = Map::new();
                map.insert("name".into(), json!(name));
                map.insert("description".into(), json!(description));
                map.insert("input_schema".into(), parameters.clone());
                if *strict {
                    map.insert("strict".into(), json!(true));
                }
                encoded.push(Value::Object(map));
            }
            ToolDefinition::Provider(ProviderTool::WebSearch {
                max_uses,
                allowed_domains,
                blocked_domains,
            }) => {
                let mut map = Map::new();
                map.insert("type".into(), json!("web_search_20250305"));
                map.insert("name".into(), json!("web_search"));
                if let Some(max) = max_uses {
                    map.insert("max_uses".into(), json!(max));
                }
                if !allowed_domains.is_empty() {
                    map.insert("allowed_domains".into(), json!(allowed_domains));
                }
                if !blocked_domains.is_empty() {
                    map.insert("blocked_domains".into(), json!(blocked_domains));
                }
                encoded.push(Value::Object(map));
            }
            ToolDefinition::Provider(ProviderTool::WebFetch {
                max_uses,
                allowed_domains,
            }) => {
                let mut map = Map::new();
                map.insert("type".into(), json!("web_fetch_20250910"));
                map.insert("name".into(), json!("web_fetch"));
                if let Some(max) = max_uses {
                    map.insert("max_uses".into(), json!(max));
                }
                if !allowed_domains.is_empty() {
                    map.insert("allowed_domains".into(), json!(allowed_domains));
                }
                encoded.push(Value::Object(map));
            }
            ToolDefinition::Provider(_) => {}
        }
    }
    encoded
}

fn encode_tool_choice(choice: &ToolChoice) -> Value {
    match choice {
        ToolChoice::Auto => json!({ "type": "auto" }),
        ToolChoice::None => json!({ "type": "none" }),
        ToolChoice::Required => json!({ "type": "any" }),
        ToolChoice::Tool(name) => json!({ "type": "tool", "name": name }),
    }
}

fn supports_sampling_params(model: &str, thinking_enabled: bool) -> bool {
    if thinking_enabled {
        return false;
    }
    let lower = model.trim().to_ascii_lowercase();
    let lower = lower.strip_prefix("anthropic/").unwrap_or(&lower);
    !(lower.starts_with("claude-5")
        || lower.starts_with("claude-opus-5")
        || lower.starts_with("claude-sonnet-5")
        || lower.starts_with("claude-haiku-5")
        || lower.starts_with("claude-fable-5")
        || lower.starts_with("claude-mythos-5"))
}

fn history_has_tool_blocks(messages: &[Message]) -> bool {
    messages.iter().any(|message| {
        message
            .content
            .iter()
            .any(|part| matches!(part, ContentPart::ToolCall(_) | ContentPart::ToolResult(_)))
    })
}

/// Normalize a JSON Schema for Anthropic's structured-output grammar compiler, which rejects
/// numeric/string/array range keywords (`minimum`, `maximum`, `minLength`, `maxLength`, `minItems`,
/// `maxItems`, `pattern`, `multipleOf`). Those bounds are moved into `description` hints for the
/// model while `Schema::validate()` still enforces them at runtime.
fn normalize_anthropic_schema(schema: &Value) -> Value {
    const STRIPPED: &[&str] = &[
        "minimum",
        "maximum",
        "exclusiveMinimum",
        "exclusiveMaximum",
        "multipleOf",
        "minLength",
        "maxLength",
        "minItems",
        "maxItems",
        "pattern",
    ];

    let Some(obj) = schema.as_object() else {
        return schema.clone();
    };

    let mut out = Map::new();
    let mut hints = Vec::new();

    for (key, value) in obj {
        if STRIPPED.contains(&key.as_str()) {
            hints.push(format!("{key}: {value}"));
            continue;
        }
        match key.as_str() {
            "properties" => {
                if let Some(props) = value.as_object() {
                    let mut normalized = Map::new();
                    for (prop_key, prop_val) in props {
                        normalized.insert(prop_key.clone(), normalize_anthropic_schema(prop_val));
                    }
                    out.insert(key.clone(), Value::Object(normalized));
                }
            }
            "items" => {
                out.insert(key.clone(), normalize_anthropic_schema(value));
            }
            "anyOf" | "oneOf" | "allOf" => {
                if let Some(variants) = value.as_array() {
                    out.insert(
                        key.clone(),
                        Value::Array(variants.iter().map(normalize_anthropic_schema).collect()),
                    );
                }
            }
            _ => {
                out.insert(key.clone(), value.clone());
            }
        }
    }

    if out.contains_key("properties") {
        out.insert("additionalProperties".into(), Value::Bool(false));
    }

    if !hints.is_empty() {
        let suffix = format!("Constraints: {}.", hints.join(", "));
        let desc = match out.get("description").and_then(Value::as_str) {
            Some(existing) if !existing.is_empty() => format!("{existing} ({suffix})"),
            _ => suffix,
        };
        out.insert("description".into(), Value::String(desc));
    }

    Value::Object(out)
}

fn uses_adaptive_thinking(model: &str) -> bool {
    let lower = model.to_ascii_lowercase();
    // Claude 3.x and 4.0–4.5 use explicit `budget_tokens`; Claude 4.6+ and 5.x use adaptive thinking.
    !(lower.contains("-3-")
        || lower.contains("-3.")
        || lower.contains("-4-0")
        || lower.contains("-4-1")
        || lower.contains("-4-5")
        || lower.ends_with("-4"))
}

fn encode_reasoning(model: &str, effort: ReasoningEffort) -> Option<(Value, Option<&'static str>)> {
    if matches!(effort, ReasoningEffort::ProviderDefault) {
        return None;
    }
    if matches!(effort, ReasoningEffort::None) {
        return Some((json!({ "type": "disabled" }), None));
    }

    if uses_adaptive_thinking(model) {
        let level = match effort {
            ReasoningEffort::Minimal | ReasoningEffort::Low => "low",
            ReasoningEffort::Medium => "medium",
            ReasoningEffort::High => "high",
            ReasoningEffort::Max => "max",
            ReasoningEffort::ProviderDefault | ReasoningEffort::None => unreachable!(),
        };
        return Some((json!({ "type": "adaptive" }), Some(level)));
    }

    let budget = match effort {
        ReasoningEffort::Minimal => 1024,
        ReasoningEffort::Low => 2048,
        ReasoningEffort::Medium => 4096,
        ReasoningEffort::High => 10240,
        ReasoningEffort::Max => 24576,
        ReasoningEffort::ProviderDefault | ReasoningEffort::None => unreachable!(),
    };
    Some((json!({ "type": "enabled", "budget_tokens": budget }), None))
}

fn merge_anthropic_usage(acc: &mut Map<String, Value>, raw: &Value) {
    let Some(obj) = raw.as_object() else {
        return;
    };
    for (key, value) in obj {
        if value.is_null() {
            continue;
        }
        if let Some(incoming_obj) = value.as_object()
            && let Some(existing_obj) = acc.get_mut(key).and_then(Value::as_object_mut)
        {
            for (nested_key, nested_value) in incoming_obj {
                if !nested_value.is_null() {
                    existing_obj.insert(nested_key.clone(), nested_value.clone());
                }
            }
            continue;
        }
        acc.insert(key.clone(), value.clone());
    }
}

fn parse_anthropic_usage(raw: &Map<String, Value>) -> Usage {
    let input = raw.get("input_tokens").and_then(Value::as_u64).unwrap_or(0);
    let cache_read = raw.get("cache_read_input_tokens").and_then(Value::as_u64);
    let cache_write = raw.get("cache_creation_input_tokens").and_then(Value::as_u64);
    let output = raw.get("output_tokens").and_then(Value::as_u64).unwrap_or(0);
    let reasoning = raw
        .get("output_tokens_details")
        .and_then(|details| details.get("thinking_tokens"))
        .and_then(Value::as_u64);

    // Anthropic reports input tokens exclusive of the cache buckets...
    Usage {
        input_tokens: input
            .saturating_add(cache_read.unwrap_or(0))
            .saturating_add(cache_write.unwrap_or(0)),
        output_tokens: output,
        cache_read_input_tokens: cache_read,
        cache_write_input_tokens: cache_write,
        reasoning_tokens: reasoning,
    }
}

fn map_anthropic_stream_error(provider: &str, error_type: &str, message: &str) -> Error {
    let lower = message.to_ascii_lowercase();
    if error_type == "billing_error"
        || lower.contains("credit balance is too low")
        || lower.contains("insufficient credits")
    {
        return Error::from(InsufficientCredits::new(provider, message));
    }

    match error_type {
        "overloaded_error" => Error::from(Overloaded::new(provider, message, None)),
        "rate_limit_error" => Error::from(RateLimited::new(provider, message, None)),
        "invalid_request_error" => {
            Error::from(ProviderError::new(provider, Some(400), message, false).with_code(error_type))
        }
        "authentication_error" => {
            Error::from(ProviderError::new(provider, Some(401), message, false).with_code(error_type))
        }
        "permission_error" => {
            Error::from(ProviderError::new(provider, Some(403), message, false).with_code(error_type))
        }
        "not_found_error" => Error::from(ProviderError::new(provider, Some(404), message, false).with_code(error_type)),
        "request_too_large" => {
            Error::from(ProviderError::new(provider, Some(413), message, false).with_code(error_type))
        }
        "api_error" => Error::from(ProviderError::new(provider, Some(500), message, true).with_code(error_type)),
        _ => Error::from(ProviderError::new(provider, None, message, false).with_code(error_type)),
    }
}

fn map_anthropic_stop_reason(reason: &str) -> FinishReason {
    match reason {
        "end_turn" | "stop_sequence" => FinishReason::Stop,
        "tool_use" => FinishReason::ToolCalls,
        "max_tokens" => FinishReason::Length,
        "pause_turn" => FinishReason::Continue,
        "refusal" => FinishReason::ContentFilter,
        _ => FinishReason::Unknown,
    }
}

fn parse_citation(value: Option<&Value>) -> Option<Citation> {
    let value = value?;
    let url = value.get("url").and_then(Value::as_str)?;
    Some(Citation {
        url: url.to_owned(),
        title: value.get("title").and_then(Value::as_str).map(str::to_owned),
        cited_text: value.get("cited_text").and_then(Value::as_str).map(str::to_owned),
    })
}
