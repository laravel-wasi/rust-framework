//! OpenAI Chat Completions compatible provider (`/v1/chat/completions`), covering Ollama, Groq,
//! DeepSeek, Mistral, OpenRouter, xAI, vLLM, and LM Studio.

use std::collections::BTreeMap;

use futures_util::StreamExt;
use futures_util::future::BoxFuture;
use serde_json::{Map, Value, json};

use super::{
    image_mime_for_format, map_http_error, parse_openai_audio_response, parse_openai_embeddings_response,
    parse_openai_image_response, parse_openai_transcription_response, push_form_value, require_text_embedding_inputs,
};
use crate::ai::audio::{AudioProviderResponse, AudioRequest, Voice};
use crate::ai::config::OpenAiCompatible;
use crate::ai::embeddings::{EmbeddingProviderResponse, EmbeddingRequest};
use crate::ai::error::ProviderError;
use crate::ai::image::{ImageProviderResponse, ImageRequest, ImageSize};
use crate::ai::message::{AttachmentSource, ContentPart, FinishReason, Message, Role, Usage};
use crate::ai::provider::{AudioProvider, EmbeddingProvider, ImageProvider, TextProvider, TranscriptionProvider};
use crate::ai::step::{ResponseFormat, StepEvent, StepRequest, StepResponse, StepStream};
use crate::ai::tool::{ToolCall, ToolChoice, ToolDefinition};
use crate::ai::transcription::{TranscriptionProviderResponse, TranscriptionRequest};
use crate::http::client;
use crate::{Error, Result};

pub(crate) struct OpenAiCompatibleProvider {
    name: String,
    config: OpenAiCompatible,
}

impl OpenAiCompatibleProvider {
    pub(crate) fn new(name: &str, config: OpenAiCompatible) -> Self {
        Self {
            name: name.to_owned(),
            config,
        }
    }

    fn endpoint(&self) -> String {
        format!("{}/chat/completions", self.config.base_url.trim_end_matches('/'))
    }

    fn embeddings_endpoint(&self) -> String {
        format!("{}/embeddings", self.config.base_url.trim_end_matches('/'))
    }

    async fn generate_embeddings(&self, request: &EmbeddingRequest) -> Result<EmbeddingProviderResponse> {
        let texts = require_text_embedding_inputs(&self.name, &request.inputs)?;
        let mut body = Map::new();
        body.insert("model".into(), json!(request.model));
        body.insert("input".into(), json!(texts));
        // Only send `dimensions` when explicitly set so arbitrary endpoints use native dimensions...
        if let Some(dimensions) = request.dimensions {
            body.insert("dimensions".into(), json!(dimensions));
        }
        body.extend(request.provider_options.clone());

        let mut req = client::post(self.embeddings_endpoint()).json(Value::Object(body));
        if let Some(api_key) = self.config.api_key.as_deref().filter(|k| !k.is_empty()) {
            req = req.token(api_key);
        }
        for (name, value) in &self.config.headers {
            req = req.header(name, value);
        }
        for (name, value) in &request.headers {
            req = req.header(name, value);
        }
        if let Some(timeout) = request.timeout {
            req = req.total_timeout(timeout);
        }

        let response = req.await?;
        if !response.successful() {
            return Err(map_http_error(&self.name, &response));
        }

        let payload: Value = response.json().map_err(|error| {
            Error::from(ProviderError::new(
                &self.name,
                Some(response.status().as_u16()),
                format!("invalid OpenAI-compatible embeddings JSON: {error}"),
                false,
            ))
        })?;
        parse_openai_embeddings_response(&self.name, &request.model, &payload)
    }

    fn build_body(&self, request: &StepRequest, stream: bool) -> Value {
        let mut body = Map::new();
        body.insert("model".into(), json!(request.model));
        body.insert("stream".into(), json!(stream));
        if stream {
            body.insert("stream_options".into(), json!({ "include_usage": true }));
        }

        let mut messages = Vec::new();
        if let Some(instructions) = &request.instructions
            && !instructions.is_empty()
        {
            messages.push(json!({ "role": "system", "content": instructions }));
        }
        messages.extend(encode_messages(&request.messages));
        body.insert("messages".into(), Value::Array(messages));

        if let Some(max_tokens) = request.max_tokens {
            body.insert("max_tokens".into(), json!(max_tokens));
        }
        if let Some(temp) = request.temperature {
            body.insert("temperature".into(), json!(temp));
        }
        if let Some(top_p) = request.top_p {
            body.insert("top_p".into(), json!(top_p));
        }
        if !request.stop_sequences.is_empty() {
            body.insert("stop".into(), json!(request.stop_sequences));
        }

        if let Some(effort) = encode_chat_reasoning(request.reasoning) {
            body.insert("reasoning_effort".into(), json!(effort));
        }

        let tools: Vec<Value> = request
            .tools
            .iter()
            .filter_map(|tool| match tool {
                ToolDefinition::Function {
                    name,
                    description,
                    parameters,
                    strict,
                } => {
                    let wire_params = if *strict {
                        super::normalize_openai_strict_schema(parameters)
                    } else {
                        parameters.clone()
                    };
                    Some(json!({
                        "type": "function",
                        "function": {
                            "name": name,
                            "description": description,
                            "parameters": wire_params,
                            "strict": strict,
                        }
                    }))
                }
                ToolDefinition::Provider(_) => None,
            })
            .collect();
        if !tools.is_empty() {
            body.insert("tools".into(), Value::Array(tools));
        }

        if let Some(choice) = &request.tool_choice {
            body.insert("tool_choice".into(), encode_tool_choice(choice));
        }

        if let ResponseFormat::JsonSchema {
            name,
            description,
            schema,
            strict,
        } = &request.response_format
        {
            let mut inner = Map::new();
            inner.insert("name".into(), json!(name));
            let wire_schema = if *strict {
                super::normalize_openai_strict_schema(schema)
            } else {
                schema.clone()
            };
            inner.insert("schema".into(), wire_schema);
            inner.insert("strict".into(), json!(strict));
            if let Some(desc) = description {
                inner.insert("description".into(), json!(desc));
            }
            body.insert(
                "response_format".into(),
                json!({ "type": "json_schema", "json_schema": Value::Object(inner) }),
            );
        }

        if let Some(extra) = request.provider_options.for_provider(&self.name) {
            for (key, value) in extra {
                body.insert(key.clone(), value.clone());
            }
        }

        Value::Object(body)
    }

    fn prepare_http(&self, request: &StepRequest, body: Value) -> client::PendingRequest {
        let mut req = client::post(self.endpoint()).json(body);
        if let Some(key) = &self.config.api_key
            && !key.is_empty()
        {
            req = req.token(key);
        }
        for (name, value) in &self.config.headers {
            req = req.header(name, value);
        }
        if let Some(timeout) = request.timeout {
            req = req.total_timeout(timeout);
        }
        req
    }
    fn apply_headers(
        &self,
        mut req: client::PendingRequest,
        headers: &BTreeMap<String, String>,
    ) -> client::PendingRequest {
        if let Some(api_key) = self.config.api_key.as_deref().filter(|k| !k.is_empty()) {
            req = req.token(api_key);
        }
        for (name, value) in &self.config.headers {
            req = req.header(name, value);
        }
        for (name, value) in headers {
            req = req.header(name, value);
        }
        req
    }

    async fn generate_image_inner(&self, request: &ImageRequest) -> Result<ImageProviderResponse> {
        let base = self.config.base_url.trim_end_matches('/');
        let output_mime = image_mime_for_format(request.provider_options.get("output_format").and_then(Value::as_str));

        let mut body = Map::new();
        body.extend(request.provider_options.clone());
        body.insert("model".into(), json!(request.model));
        body.insert("prompt".into(), json!(request.prompt));
        body.entry("response_format").or_insert_with(|| json!("b64_json"));
        if let Some(size) = &request.size {
            let mapped = match size {
                ImageSize::Square => "1024x1024",
                ImageSize::Portrait => "1024x1536",
                ImageSize::Landscape => "1536x1024",
                ImageSize::Custom(s) => s.as_str(),
            };
            body.insert("size".into(), json!(mapped));
        }
        if let Some(quality) = request.quality {
            body.insert("quality".into(), json!(quality.as_str()));
        }

        let response = self
            .apply_headers(client::post(format!("{base}/images/generations")), &request.headers)
            .json(Value::Object(body))
            .total_timeout(request.timeout)
            .await?;

        if !response.successful() {
            return Err(map_http_error(&self.name, &response));
        }

        let payload: Value = response.json().map_err(|error| {
            Error::from(ProviderError::new(
                &self.name,
                Some(response.status().as_u16()),
                format!("invalid OpenAI-compatible image JSON: {error}"),
                false,
            ))
        })?;
        parse_openai_image_response(&self.name, &request.model, output_mime, &payload)
    }

    async fn generate_audio_inner(&self, request: &AudioRequest) -> Result<AudioProviderResponse> {
        let base = self.config.base_url.trim_end_matches('/');
        let voice = match &request.voice {
            Voice::Male => "ash",
            Voice::Female => "alloy",
            Voice::Custom(name) => name.as_str(),
        };

        let mut body = Map::new();
        body.extend(request.provider_options.clone());
        body.insert("model".into(), json!(request.model));
        body.insert("input".into(), json!(request.text));
        body.insert("voice".into(), json!(voice));
        let response_format = body
            .entry("response_format")
            .or_insert_with(|| json!("mp3"))
            .as_str()
            .unwrap_or("mp3")
            .to_owned();
        if let Some(instructions) = request.instructions.as_deref().filter(|s| !s.trim().is_empty()) {
            body.insert("instructions".into(), json!(instructions));
        }

        let response = self
            .apply_headers(client::post(format!("{base}/audio/speech")), &request.headers)
            .json(Value::Object(body))
            .total_timeout(request.timeout)
            .await?;

        if !response.successful() {
            return Err(map_http_error(&self.name, &response));
        }

        Ok(parse_openai_audio_response(request, &response_format, &response))
    }

    async fn transcribe_inner(&self, request: &TranscriptionRequest) -> Result<TranscriptionProviderResponse> {
        let base = self.config.base_url.trim_end_matches('/');
        let bytes = request.audio.raw_bytes()?;
        let filename = request.audio.resolved_filename("audio");
        let part = client::Attachment::from_data(bytes, filename).mime(&request.audio.media_type);

        let mut fields: Vec<(String, String)> = Vec::new();
        fields.push(("model".to_owned(), request.model.clone()));
        if let Some(language) = &request.language {
            fields.push(("language".to_owned(), language.clone()));
        }
        if !request.provider_options.contains_key("response_format") {
            fields.push((
                "response_format".to_owned(),
                if request.diarize { "diarized_json" } else { "json" }.to_owned(),
            ));
        }
        for (key, value) in &request.provider_options {
            push_form_value(&mut fields, key, value);
        }

        let response = self
            .apply_headers(client::post(format!("{base}/audio/transcriptions")), &request.headers)
            .attach("file", part)
            .form(&fields)
            .total_timeout(request.timeout)
            .await?;

        if !response.successful() {
            return Err(map_http_error(&self.name, &response));
        }

        let payload: Value = response.json().map_err(|error| {
            Error::from(ProviderError::new(
                &self.name,
                Some(response.status().as_u16()),
                format!("invalid OpenAI-compatible transcription JSON: {error}"),
                false,
            ))
        })?;
        Ok(parse_openai_transcription_response(&request.model, &payload))
    }
}

impl ImageProvider for OpenAiCompatibleProvider {
    fn generate_image<'a>(&'a self, request: &'a ImageRequest) -> BoxFuture<'a, Result<ImageProviderResponse>> {
        Box::pin(self.generate_image_inner(request))
    }
}

impl AudioProvider for OpenAiCompatibleProvider {
    fn generate_audio<'a>(&'a self, request: &'a AudioRequest) -> BoxFuture<'a, Result<AudioProviderResponse>> {
        Box::pin(self.generate_audio_inner(request))
    }
}

impl TranscriptionProvider for OpenAiCompatibleProvider {
    fn transcribe<'a>(
        &'a self,
        request: &'a TranscriptionRequest,
    ) -> BoxFuture<'a, Result<TranscriptionProviderResponse>> {
        Box::pin(self.transcribe_inner(request))
    }
}

impl EmbeddingProvider for OpenAiCompatibleProvider {
    fn embed<'a>(&'a self, request: &'a EmbeddingRequest) -> BoxFuture<'a, Result<EmbeddingProviderResponse>> {
        Box::pin(self.generate_embeddings(request))
    }
}

impl TextProvider for OpenAiCompatibleProvider {
    async fn stream_step(&self, request: &StepRequest) -> Result<StepStream> {
        let body = self.build_body(request, true);
        let streamed = self.prepare_http(request, body).stream().await?;

        if !streamed.successful() {
            let full = streamed.into_response().await?;
            return Err(map_http_error(&self.name, &full));
        }

        let sse = streamed.events();
        let state = ChatStreamState::new(self.name.clone(), request.model.clone());

        let out = futures_util::stream::unfold(
            (sse, state, Vec::<Result<StepEvent>>::new(), false),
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
                            if data == "[DONE]" {
                                state.emit_finish(&mut pending_events);
                                if !pending_events.is_empty() {
                                    let next = pending_events.remove(0);
                                    return Some((next, (sse, state, pending_events, true)));
                                }
                                return None;
                            }
                            match serde_json::from_str::<Value>(data) {
                                Ok(payload) => state.handle_chunk(&payload, &mut pending_events),
                                Err(error) => {
                                    return Some((
                                        Err(Error::from(ProviderError::new(
                                            &state.provider,
                                            None,
                                            format!("invalid Chat Completions SSE JSON: {error}"),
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
        let response = self.prepare_http(request, body).await?;
        if !response.successful() {
            return Err(map_http_error(&self.name, &response));
        }

        let payload: Value = response.json()?;
        Ok(parse_response(&self.name, &request.model, &payload))
    }
}

struct ChatStreamState {
    provider: String,
    model: String,
    response_id: Option<String>,
    text: String,
    reasoning: String,
    usage: Usage,
    finish_reason: FinishReason,
    raw_finish_reason: Option<String>,
    text_started: bool,
    reasoning_started: bool,
    calls: BTreeMap<usize, (String, String, String)>,
    finished: bool,
}

impl ChatStreamState {
    fn new(provider: String, model: String) -> Self {
        Self {
            provider,
            model,
            response_id: None,
            text: String::new(),
            reasoning: String::new(),
            usage: Usage::default(),
            finish_reason: FinishReason::Stop,
            raw_finish_reason: None,
            text_started: false,
            reasoning_started: false,
            calls: BTreeMap::new(),
            finished: false,
        }
    }

    fn handle_chunk(&mut self, payload: &Value, out: &mut Vec<Result<StepEvent>>) {
        if let Some(id) = payload.get("id").and_then(Value::as_str) {
            self.response_id = Some(id.to_owned());
        }
        if let Some(model) = payload.get("model").and_then(Value::as_str) {
            self.model = model.to_owned();
        }
        if let Some(usage) = payload.get("usage")
            && usage.is_object()
        {
            self.usage = parse_chat_usage(usage);
            out.push(Ok(StepEvent::Usage(self.usage.clone())));
        }

        let Some(choice) = payload.pointer("/choices/0") else {
            return;
        };

        if let Some(delta) = choice.get("delta") {
            if let Some(reasoning_piece) = delta
                .get("reasoning_content")
                .or_else(|| delta.get("reasoning"))
                .and_then(Value::as_str)
                && !reasoning_piece.is_empty()
            {
                if !self.reasoning_started {
                    self.reasoning_started = true;
                    out.push(Ok(StepEvent::ReasoningStart {
                        id: "reasoning_0".into(),
                    }));
                }
                self.reasoning.push_str(reasoning_piece);
                out.push(Ok(StepEvent::ReasoningDelta {
                    id: "reasoning_0".into(),
                    delta: reasoning_piece.to_owned(),
                }));
            }

            if let Some(piece) = delta.get("content").and_then(Value::as_str)
                && !piece.is_empty()
            {
                if self.reasoning_started {
                    self.reasoning_started = false;
                    out.push(Ok(StepEvent::ReasoningEnd {
                        id: "reasoning_0".into(),
                    }));
                }
                if !self.text_started {
                    self.text_started = true;
                    out.push(Ok(StepEvent::TextStart { id: "text_0".into() }));
                }
                self.text.push_str(piece);
                out.push(Ok(StepEvent::TextDelta {
                    id: "text_0".into(),
                    delta: piece.to_owned(),
                }));
            }

            if let Some(tool_deltas) = delta.get("tool_calls").and_then(Value::as_array) {
                for tc in tool_deltas {
                    let index = tc.get("index").and_then(Value::as_u64).unwrap_or(0) as usize;
                    let entry = self.calls.entry(index).or_insert_with(|| {
                        let id = tc
                            .get("id")
                            .and_then(Value::as_str)
                            .map(str::to_owned)
                            .unwrap_or_else(|| format!("call_{index}"));
                        let name = tc
                            .pointer("/function/name")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_owned();
                        out.push(Ok(StepEvent::ToolInputStart {
                            id: id.clone(),
                            tool_name: name.clone(),
                        }));
                        (id, name, String::new())
                    });
                    if let Some(id) = tc.get("id").and_then(Value::as_str)
                        && !id.is_empty()
                    {
                        entry.0 = id.to_owned();
                    }
                    if let Some(name) = tc.pointer("/function/name").and_then(Value::as_str)
                        && !name.is_empty()
                    {
                        entry.1 = name.to_owned();
                    }
                    if let Some(args_delta) = tc.pointer("/function/arguments").and_then(Value::as_str)
                        && !args_delta.is_empty()
                    {
                        entry.2.push_str(args_delta);
                        out.push(Ok(StepEvent::ToolInputDelta {
                            id: entry.0.clone(),
                            delta: args_delta.to_owned(),
                        }));
                    }
                }
            }
        }

        if let Some(reason) = choice.get("finish_reason").and_then(Value::as_str) {
            self.raw_finish_reason = Some(reason.to_owned());
            self.finish_reason = map_chat_finish(reason);
        }
    }

    fn emit_finish(&mut self, out: &mut Vec<Result<StepEvent>>) {
        if self.finished {
            return;
        }
        self.finished = true;

        if self.reasoning_started {
            self.reasoning_started = false;
            out.push(Ok(StepEvent::ReasoningEnd {
                id: "reasoning_0".into(),
            }));
        }
        if self.text_started {
            self.text_started = false;
            out.push(Ok(StepEvent::TextEnd { id: "text_0".into() }));
        }

        let mut tool_calls = Vec::new();
        for (_, (id, name, raw_args)) in std::mem::take(&mut self.calls) {
            let arguments: Value = if raw_args.trim().is_empty() {
                json!({})
            } else {
                serde_json::from_str(&raw_args).unwrap_or_else(|_| Value::String(raw_args))
            };
            let call = ToolCall {
                id,
                name,
                arguments,
                result_id: None,
            };
            tool_calls.push(call.clone());
            out.push(Ok(StepEvent::ToolCall(call)));
        }

        if !tool_calls.is_empty() && self.finish_reason == FinishReason::Stop {
            self.finish_reason = FinishReason::ToolCalls;
        }

        out.push(Ok(StepEvent::Finish(StepResponse {
            text: std::mem::take(&mut self.text),
            reasoning: std::mem::take(&mut self.reasoning),
            tool_calls,
            finish_reason: self.finish_reason,
            raw_finish_reason: self.raw_finish_reason.take(),
            usage: self.usage.clone(),
            provider: self.provider.clone(),
            model: self.model.clone(),
            response_id: self.response_id.take(),
            continuation_token: None,
            replay_blocks: Vec::new(),
            citations: Vec::new(),
        })));
    }
}

fn parse_response(provider: &str, fallback_model: &str, payload: &Value) -> StepResponse {
    let choice = payload.pointer("/choices/0").unwrap_or(&Value::Null);
    let message = choice.get("message").unwrap_or(&Value::Null);
    let text = message
        .get("content")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let reasoning = message
        .get("reasoning_content")
        .or_else(|| message.get("reasoning"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();

    let mut tool_calls = Vec::new();
    if let Some(calls) = message.get("tool_calls").and_then(Value::as_array) {
        for call in calls {
            let id = call.get("id").and_then(Value::as_str).unwrap_or_default().to_owned();
            let name = call
                .pointer("/function/name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            let raw_args = call
                .pointer("/function/arguments")
                .and_then(Value::as_str)
                .unwrap_or("{}");
            let arguments: Value =
                serde_json::from_str(raw_args).unwrap_or_else(|_| Value::String(raw_args.to_owned()));
            tool_calls.push(ToolCall {
                id,
                name,
                arguments,
                result_id: None,
            });
        }
    }

    let raw_finish_reason = choice.get("finish_reason").and_then(Value::as_str).map(str::to_owned);
    let finish_reason = raw_finish_reason
        .as_deref()
        .map(map_chat_finish)
        .unwrap_or(if tool_calls.is_empty() {
            FinishReason::Stop
        } else {
            FinishReason::ToolCalls
        });

    StepResponse {
        text,
        reasoning,
        tool_calls,
        finish_reason,
        raw_finish_reason,
        usage: payload.get("usage").map(parse_chat_usage).unwrap_or_default(),
        provider: provider.to_owned(),
        model: payload
            .get("model")
            .and_then(Value::as_str)
            .unwrap_or(fallback_model)
            .to_owned(),
        response_id: payload.get("id").and_then(Value::as_str).map(str::to_owned),
        continuation_token: None,
        replay_blocks: Vec::new(),
        citations: Vec::new(),
    }
}

fn encode_messages(messages: &[Message]) -> Vec<Value> {
    let mut out = Vec::new();
    for message in messages {
        match message.role {
            Role::System => {
                let text = message.text();
                if !text.is_empty() {
                    out.push(json!({ "role": "system", "content": text }));
                }
            }
            Role::User => {
                let has_attachments = message.attachments().next().is_some();
                if !has_attachments {
                    out.push(json!({ "role": "user", "content": message.text() }));
                } else {
                    let mut parts = Vec::new();
                    for part in &message.content {
                        match part {
                            ContentPart::Text { text } if !text.is_empty() => {
                                parts.push(json!({ "type": "text", "text": text }));
                            }
                            ContentPart::Attachment(attachment) if attachment.is_image() => {
                                let url = match &attachment.source {
                                    AttachmentSource::Base64 { data } => {
                                        format!("data:{};base64,{data}", attachment.media_type)
                                    }
                                    AttachmentSource::Url { url } => url.clone(),
                                    AttachmentSource::Path { .. }
                                    | AttachmentSource::Storage { .. }
                                    | AttachmentSource::Upload { .. } => {
                                        unreachable!("attachments are resolved before provider dispatch")
                                    }
                                };
                                parts.push(json!({ "type": "image_url", "image_url": { "url": url } }));
                            }
                            _ => {}
                        }
                    }
                    out.push(json!({ "role": "user", "content": parts }));
                }
            }
            Role::Assistant => {
                let mut msg = Map::new();
                msg.insert("role".into(), json!("assistant"));
                let text = message.text();
                if !text.is_empty() {
                    msg.insert("content".into(), json!(text));
                }
                let calls: Vec<Value> = message
                    .tool_calls()
                    .map(|call| {
                        json!({
                            "id": call.id,
                            "type": "function",
                            "function": {
                                "name": call.name,
                                "arguments": serde_json::to_string(&call.arguments).unwrap_or_else(|_| "{}".to_owned()),
                            }
                        })
                    })
                    .collect();
                if !calls.is_empty() {
                    msg.insert("tool_calls".into(), Value::Array(calls));
                }
                out.push(Value::Object(msg));
            }
            Role::Tool => {
                for result in message.tool_results_iter() {
                    out.push(json!({
                        "role": "tool",
                        "tool_call_id": result.id,
                        "content": result.output.as_text(),
                    }));
                }
            }
        }
    }
    out
}

fn encode_tool_choice(choice: &ToolChoice) -> Value {
    match choice {
        ToolChoice::Auto => json!("auto"),
        ToolChoice::None => json!("none"),
        ToolChoice::Required => json!("required"),
        ToolChoice::Tool(name) => json!({ "type": "function", "function": { "name": name } }),
    }
}

fn encode_chat_reasoning(effort: super::super::message::ReasoningEffort) -> Option<&'static str> {
    use super::super::message::ReasoningEffort;
    match effort {
        ReasoningEffort::ProviderDefault => None,
        ReasoningEffort::None => Some("none"),
        ReasoningEffort::Minimal => Some("minimal"),
        ReasoningEffort::Low => Some("low"),
        ReasoningEffort::Medium => Some("medium"),
        ReasoningEffort::High => Some("high"),
        ReasoningEffort::Max => Some("xhigh"),
    }
}

fn parse_chat_usage(raw: &Value) -> Usage {
    Usage {
        input_tokens: raw.get("prompt_tokens").and_then(Value::as_u64).unwrap_or(0),
        output_tokens: raw.get("completion_tokens").and_then(Value::as_u64).unwrap_or(0),
        cache_read_input_tokens: raw
            .pointer("/prompt_tokens_details/cached_tokens")
            .and_then(Value::as_u64),
        cache_write_input_tokens: raw
            .pointer("/prompt_tokens_details/cache_write_tokens")
            .and_then(Value::as_u64),
        reasoning_tokens: raw
            .pointer("/completion_tokens_details/reasoning_tokens")
            .and_then(Value::as_u64),
    }
}

fn map_chat_finish(reason: &str) -> FinishReason {
    match reason {
        "stop" => FinishReason::Stop,
        "tool_calls" | "function_call" => FinishReason::ToolCalls,
        "length" => FinishReason::Length,
        "content_filter" => FinishReason::ContentFilter,
        _ => FinishReason::Unknown,
    }
}
