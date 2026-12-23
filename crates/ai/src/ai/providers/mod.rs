//! Built-in text provider implementations using `laravel::http::client`.

mod anthropic;
mod eleven_labs;
mod gemini;
mod laravel_cloud;
mod openai;
mod openai_compatible;
mod typesafe;
mod xai;

pub(crate) use anthropic::AnthropicProvider;
pub(crate) use eleven_labs::ElevenLabsProvider;
pub(crate) use gemini::GeminiProvider;
pub(crate) use laravel_cloud::LaravelCloudProvider;
pub(crate) use openai::OpenAiProvider;
pub(crate) use openai_compatible::OpenAiCompatibleProvider;
pub(crate) use typesafe::{
    TypeSafeProvider, encode_evaluate_body, encode_questions, parse_classification_response, send_evaluate_request,
};
pub(crate) use xai::XaiProvider;

/// Normalize a JSON Schema for OpenAI's `strict: true` mode: every `object` schema sets
/// `additionalProperties: false` and lists every property key in `required`, turning originally
/// optional properties into nullable types so `Option<T>` deserializes cleanly.
pub(crate) fn normalize_openai_strict_schema(schema: &Value) -> Value {
    let Some(obj) = schema.as_object() else {
        return schema.clone();
    };

    let mut out = obj.clone();

    if let Some(Value::Object(props)) = obj.get("properties") {
        let orig_required: std::collections::HashSet<&str> = obj
            .get("required")
            .and_then(Value::as_array)
            .map(|arr| arr.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default();

        let mut new_props = serde_json::Map::new();
        let mut all_required = Vec::with_capacity(props.len());
        for (key, prop_schema) in props {
            let mut normalized = normalize_openai_strict_schema(prop_schema);
            if !orig_required.contains(key.as_str()) {
                normalized = make_nullable(normalized);
            }
            new_props.insert(key.clone(), normalized);
            all_required.push(Value::String(key.clone()));
        }

        out.insert("properties".into(), Value::Object(new_props));
        out.insert("required".into(), Value::Array(all_required));
        out.insert("additionalProperties".into(), Value::Bool(false));
    }

    if let Some(items) = obj.get("items") {
        out.insert("items".into(), normalize_openai_strict_schema(items));
    }

    for combinator in ["anyOf", "oneOf", "allOf"] {
        if let Some(Value::Array(variants)) = obj.get(combinator) {
            out.insert(
                combinator.into(),
                Value::Array(variants.iter().map(normalize_openai_strict_schema).collect()),
            );
        }
    }

    Value::Object(out)
}

fn make_nullable(schema: Value) -> Value {
    if let Some(obj) = schema.as_object() {
        if let Some(Value::String(ty)) = obj.get("type") {
            if ty == "null" {
                return schema;
            }
            let mut updated = obj.clone();
            updated.insert("type".into(), serde_json::json!([ty, "null"]));
            return Value::Object(updated);
        }
        if let Some(Value::Array(types)) = obj.get("type") {
            if types.iter().any(|t| t.as_str() == Some("null")) {
                return schema;
            }
            let mut updated = obj.clone();
            let mut next = types.clone();
            next.push(serde_json::json!("null"));
            updated.insert("type".into(), Value::Array(next));
            return Value::Object(updated);
        }
    }
    serde_json::json!({ "anyOf": [schema, { "type": "null" }] })
}

use base64::Engine as _;
use serde_json::Value;

use super::audio::{AudioProviderResponse, AudioRequest};
use super::embeddings::{Embedding, EmbeddingInput, EmbeddingProviderResponse};
use super::error::{InsufficientCredits, Overloaded, ProviderError, RateLimited, parse_retry_after};
use super::image::{GeneratedImage, ImageProviderResponse, ImageUsage};
use super::media::decode_base64;
use super::message::Usage;
use super::transcription::{TranscriptionProviderResponse, TranscriptionSegment, TranscriptionUsage};
use crate::http::client::Response;
use crate::{Error, Result};

/// Append a JSON value to a list of multipart/form fields. Arrays expand into repeated `key[]`
/// entries; objects serialize as JSON strings.
pub(crate) fn push_form_value(fields: &mut Vec<(String, String)>, key: &str, value: &Value) {
    match value {
        Value::Null => {}
        Value::String(s) => fields.push((key.to_owned(), s.clone())),
        Value::Bool(b) => fields.push((key.to_owned(), if *b { "true" } else { "false" }.to_owned())),
        Value::Number(n) => fields.push((key.to_owned(), n.to_string())),
        Value::Array(items) => {
            let field_key = if key.ends_with("[]") {
                key.to_owned()
            } else {
                format!("{key}[]")
            };
            for item in items {
                push_form_value(fields, &field_key, item);
            }
        }
        Value::Object(_) => fields.push((key.to_owned(), value.to_string())),
    }
}

/// Infer the MIME type for an OpenAI-style audio `response_format` option.
pub(crate) fn audio_mime_for_format(format: &str) -> &'static str {
    match format {
        "wav" => "audio/wav",
        "opus" => "audio/opus",
        "flac" => "audio/flac",
        "aac" => "audio/aac",
        "pcm" => "audio/pcm",
        _ => "audio/mpeg",
    }
}

/// Infer the MIME type for an OpenAI-style image `output_format` option.
pub(crate) fn image_mime_for_format(format: Option<&str>) -> &'static str {
    match format {
        Some("jpeg" | "jpg") => "image/jpeg",
        Some("webp") => "image/webp",
        _ => "image/png",
    }
}

/// Parse an OpenAI-format `/images/generations` or `/images/edits` JSON payload.
pub(crate) fn parse_openai_image_response(
    provider: &str,
    requested_model: &str,
    default_mime: &str,
    payload: &Value,
) -> Result<ImageProviderResponse> {
    let items = payload.get("data").and_then(Value::as_array).ok_or_else(|| {
        Error::from(ProviderError::new(
            provider,
            None,
            "image response missing `data` array",
            false,
        ))
    })?;

    let mut images = Vec::with_capacity(items.len());
    for item in items {
        let encoded = item.get("b64_json").and_then(Value::as_str).ok_or_else(|| {
            Error::from(ProviderError::new(
                provider,
                None,
                "image response item missing `b64_json` field",
                false,
            ))
        })?;
        let bytes = decode_base64(provider, encoded, "image")?;
        images.push(GeneratedImage::new(bytes, default_mime));
    }

    let usage_obj = payload.get("usage");
    let usage = ImageUsage {
        tokens: Usage {
            input_tokens: usage_obj
                .and_then(|u| u.get("input_tokens"))
                .and_then(Value::as_u64)
                .unwrap_or(0),
            output_tokens: usage_obj
                .and_then(|u| u.get("output_tokens"))
                .and_then(Value::as_u64)
                .unwrap_or(0),
            cache_read_input_tokens: usage_obj
                .and_then(|u| u.get("input_tokens_details"))
                .and_then(|d| d.get("cached_tokens"))
                .and_then(Value::as_u64),
            cache_write_input_tokens: None,
            reasoning_tokens: None,
        },
        image_input_tokens: usage_obj
            .and_then(|u| u.get("input_tokens_details"))
            .and_then(|d| d.get("image_tokens"))
            .and_then(Value::as_u64),
        image_output_tokens: usage_obj
            .and_then(|u| u.get("output_tokens_details"))
            .and_then(|d| d.get("image_tokens"))
            .and_then(Value::as_u64),
    };

    Ok(ImageProviderResponse {
        images,
        usage,
        model: requested_model.to_owned(),
    })
}

/// Parse an OpenAI-format `/audio/transcriptions` JSON payload.
pub(crate) fn parse_openai_transcription_response(
    requested_model: &str,
    payload: &Value,
) -> TranscriptionProviderResponse {
    let text = payload
        .get("text")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();

    let segments = payload
        .get("segments")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .map(|seg| TranscriptionSegment {
                    text: seg.get("text").and_then(Value::as_str).unwrap_or_default().to_owned(),
                    speaker: seg
                        .get("speaker")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned(),
                    start_seconds: seg.get("start").and_then(Value::as_f64).unwrap_or(0.0),
                    end_seconds: seg.get("end").and_then(Value::as_f64).unwrap_or(0.0),
                })
                .collect()
        })
        .unwrap_or_default();

    let usage_obj = payload.get("usage");
    let input_tokens = usage_obj
        .and_then(|u| u.get("input_tokens").or_else(|| u.get("prompt_tokens")))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let output_tokens = usage_obj
        .and_then(|u| u.get("output_tokens").or_else(|| u.get("completion_tokens")))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let audio_seconds = usage_obj
        .and_then(|u| u.get("seconds"))
        .and_then(Value::as_f64)
        .or_else(|| payload.get("duration").and_then(Value::as_f64));

    TranscriptionProviderResponse {
        text,
        segments,
        usage: TranscriptionUsage {
            tokens: Usage {
                input_tokens,
                output_tokens,
                ..Usage::default()
            },
            audio_seconds,
        },
        model: requested_model.to_owned(),
    }
}

/// Parse an OpenAI-format `/audio/speech` binary response.
pub(crate) fn parse_openai_audio_response(
    request: &AudioRequest,
    response_format: &str,
    response: &Response,
) -> AudioProviderResponse {
    let mime_type = response
        .header("content-type")
        .filter(|ct| !ct.is_empty() && ct.starts_with("audio/"))
        .map(str::to_owned)
        .unwrap_or_else(|| audio_mime_for_format(response_format).to_owned());

    AudioProviderResponse {
        bytes: response.bytes().to_vec(),
        mime_type,
        usage: Usage::default(),
        model: request.model.clone(),
    }
}

/// Extract plain-text inputs for text-only embedding providers, returning a clear error if any
/// multimodal attachment was included.
pub(crate) fn require_text_embedding_inputs<'a>(provider: &str, inputs: &'a [EmbeddingInput]) -> Result<Vec<&'a str>> {
    let mut texts = Vec::with_capacity(inputs.len());
    for input in inputs {
        match input {
            EmbeddingInput::Text { text } => texts.push(text.as_str()),
            EmbeddingInput::Attachment(_) | EmbeddingInput::Multimodal { .. } => {
                return Err(Error::from(ProviderError::new(
                    provider,
                    None,
                    format!(
                        "AI provider `{provider}` only supports text embeddings; use `gemini` for multimodal inputs"
                    ),
                    false,
                )));
            }
        }
    }
    Ok(texts)
}

/// Parse an OpenAI-format `/v1/embeddings` JSON payload, supporting both `base64` little-endian
/// `f32` vectors and plain JSON float arrays, sorted by `data[i].index`.
pub(crate) fn parse_openai_embeddings_response(
    provider: &str,
    requested_model: &str,
    payload: &Value,
) -> Result<EmbeddingProviderResponse> {
    let items = payload.get("data").and_then(Value::as_array).ok_or_else(|| {
        Error::from(ProviderError::new(
            provider,
            None,
            "embeddings response missing `data` array",
            false,
        ))
    })?;

    let mut indexed: Vec<(usize, Embedding)> = Vec::with_capacity(items.len());
    for (fallback_idx, item) in items.iter().enumerate() {
        let index = item
            .get("index")
            .and_then(Value::as_u64)
            .map_or(fallback_idx, |i| i as usize);
        let raw_embedding = item.get("embedding").ok_or_else(|| {
            Error::from(ProviderError::new(
                provider,
                None,
                "embeddings response item missing `embedding` field",
                false,
            ))
        })?;

        let vector = decode_embedding_value(provider, raw_embedding)?;
        indexed.push((index, Embedding::new(vector)));
    }

    indexed.sort_by_key(|(idx, _)| *idx);
    let embeddings = indexed.into_iter().map(|(_, emb)| emb).collect();

    let usage_obj = payload.get("usage");
    let input_tokens = usage_obj
        .and_then(|u| u.get("prompt_tokens").or_else(|| u.get("total_tokens")))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let model = payload
        .get("model")
        .and_then(Value::as_str)
        .filter(|m| !m.is_empty())
        .unwrap_or(requested_model)
        .to_owned();

    Ok(EmbeddingProviderResponse {
        embeddings,
        usage: Usage {
            input_tokens,
            ..Usage::default()
        },
        model,
    })
}

fn decode_embedding_value(provider: &str, value: &Value) -> Result<Vec<f32>> {
    if let Some(encoded) = value.as_str() {
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .map_err(|error| {
                Error::from(ProviderError::new(
                    provider,
                    None,
                    format!("invalid base64 embedding payload: {error}"),
                    false,
                ))
            })?;
        if bytes.len() % 4 != 0 {
            return Err(Error::from(ProviderError::new(
                provider,
                None,
                "base64 embedding byte length isn't a multiple of 4",
                false,
            )));
        }
        let floats = bytes
            .as_chunks::<4>()
            .0
            .iter()
            .map(|chunk| f32::from_le_bytes(*chunk))
            .collect();
        return Ok(floats);
    }

    if let Some(array) = value.as_array() {
        let mut floats = Vec::with_capacity(array.len());
        for num in array {
            let v = num.as_f64().ok_or_else(|| {
                Error::from(ProviderError::new(
                    provider,
                    None,
                    "embedding array contained a non-numeric value",
                    false,
                ))
            })?;
            floats.push(v as f32);
        }
        return Ok(floats);
    }

    Err(Error::from(ProviderError::new(
        provider,
        None,
        "embedding field must be a float array or base64 string",
        false,
    )))
}

/// Map an unsuccessful HTTP response from a provider into a typed AI error.
pub(crate) fn map_http_error(provider: &str, response: &Response) -> Error {
    let status = response.status().as_u16();
    let retry_after = parse_retry_after(response.header("retry-after"));
    let body = response.text();
    let parsed: Option<Value> = serde_json::from_str(&body).ok();
    let message = parsed
        .as_ref()
        .and_then(|v| {
            v.pointer("/error/message")
                .or_else(|| v.get("message"))
                .and_then(Value::as_str)
        })
        .unwrap_or_else(|| {
            if body.trim().is_empty() {
                response.status().canonical_reason().unwrap_or("request failed")
            } else {
                body.trim()
            }
        })
        .to_owned();

    let lower = message.to_ascii_lowercase();
    if status == 402
        || lower.contains("credit balance is too low")
        || lower.contains("insufficient_quota")
        || lower.contains("insufficient credits")
    {
        return Error::from(InsufficientCredits::new(provider, message));
    }

    if status == 429 {
        return Error::from(RateLimited::new(provider, message, retry_after));
    }

    if status == 503 || status == 529 || lower.contains("overloaded") {
        return Error::from(Overloaded::new(provider, message, retry_after));
    }

    let failoverable = status >= 500 || status == 408;
    let mut err = ProviderError::new(provider, Some(status), message, failoverable);
    if let Some(code) = parsed.as_ref().and_then(|v| {
        v.pointer("/error/type")
            .or_else(|| v.pointer("/error/code"))
            .and_then(Value::as_str)
    }) {
        err = err.with_code(code);
    }
    Error::from(err)
}

/// Map an unsuccessful HTTP response from the Laravel Cloud AI Model Gateway into a typed AI error.
///
/// Mirrors `HandlesLaravelCloudErrors`: treats `401`, `403`, and `429` (`error.code == "rate_limited"`
/// without a `Retry-After` header) as non-failoverable invalid API key errors, and treats
/// `[500, 502, 503, 504, 520, 522, 524, 529]` as transiently overloaded.
pub(crate) fn map_laravel_cloud_http_error(provider: &str, response: &Response) -> Error {
    let status = response.status().as_u16();
    let retry_after_header = response.header("retry-after").unwrap_or_default();
    let retry_after = parse_retry_after(Some(retry_after_header).filter(|h| !h.is_empty()));
    let body = response.text();
    let parsed: Option<Value> = serde_json::from_str(&body).ok();
    let error_code = parsed
        .as_ref()
        .and_then(|v| v.pointer("/error/code").and_then(Value::as_str));
    let message = parsed
        .as_ref()
        .and_then(|v| {
            v.pointer("/error/message")
                .or_else(|| v.get("message"))
                .and_then(Value::as_str)
        })
        .unwrap_or_else(|| {
            if body.trim().is_empty() {
                response.status().canonical_reason().unwrap_or("request failed")
            } else {
                body.trim()
            }
        })
        .to_owned();

    if status == 401
        || status == 403
        || (status == 429 && error_code == Some("rate_limited") && retry_after_header.is_empty())
    {
        return Error::from(ProviderError::new(provider, Some(status), message, false));
    }

    let lower = message.to_ascii_lowercase();
    if status == 402
        || lower.contains("credit balance is too low")
        || lower.contains("insufficient_quota")
        || lower.contains("insufficient credits")
    {
        return Error::from(InsufficientCredits::new(provider, message));
    }

    if status == 429 {
        return Error::from(RateLimited::new(provider, message, retry_after));
    }

    if matches!(status, 500 | 502 | 503 | 504 | 520 | 522 | 524 | 529) || lower.contains("overloaded") {
        return Error::from(Overloaded::new(provider, message, retry_after));
    }

    let failoverable = status >= 500 || status == 408;
    Error::from(ProviderError::new(provider, Some(status), message, failoverable))
}

/// Map an unsuccessful HTTP response from Google's Gemini Interactions API into a typed AI error.
///
/// Unwraps list-wrapped Gemini error payloads (`0.error`) and classifies `401`, `400` with
/// `API_KEY_INVALID`, and `403` unregistered/leaked-key responses as non-failoverable.
pub(crate) fn map_gemini_http_error(provider: &str, response: &Response) -> Error {
    let status = response.status().as_u16();
    let retry_after = parse_retry_after(response.header("retry-after"));
    let body = response.text();
    let parsed: Option<Value> = serde_json::from_str(&body).ok();
    let err_obj = parsed
        .as_ref()
        .and_then(|v| v.pointer("/0/error").or_else(|| v.get("error")));
    let message = err_obj
        .and_then(|e| e.get("message").and_then(Value::as_str))
        .unwrap_or_else(|| {
            if body.trim().is_empty() {
                response.status().canonical_reason().unwrap_or("request failed")
            } else {
                body.trim()
            }
        })
        .to_owned();

    let is_invalid_key = match status {
        401 => true,
        400 => err_obj
            .and_then(|e| e.get("details").and_then(Value::as_array))
            .is_some_and(|details| {
                details
                    .iter()
                    .any(|item| item.get("reason").and_then(Value::as_str) == Some("API_KEY_INVALID"))
            }),
        403 => message.contains("unregistered callers") || message.contains("reported as leaked"),
        _ => false,
    };

    if is_invalid_key {
        return Error::from(ProviderError::new(provider, Some(status), message, false));
    }

    let lower = message.to_ascii_lowercase();
    if status == 402 || lower.contains("insufficient_quota") || lower.contains("insufficient credits") {
        return Error::from(InsufficientCredits::new(provider, message));
    }

    if status == 429 {
        return Error::from(RateLimited::new(provider, message, retry_after));
    }

    if status == 503 || status == 529 || lower.contains("overloaded") {
        return Error::from(Overloaded::new(provider, message, retry_after));
    }

    let failoverable = status >= 500 || status == 408;
    Error::from(ProviderError::new(provider, Some(status), message, failoverable))
}
