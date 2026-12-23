//! TypeSafe Jev classification provider (`/v1/evaluate`) and shared System One
//! evaluate-format encoder/decoder used by Laravel Cloud (Cloudflare Clef 2) and TypeSafe Jev.

use std::collections::BTreeMap;

use futures_util::future::BoxFuture;
use serde_json::{Map, Value, json};

use super::map_http_error;
use crate::ai::classification::{
    BooleanAnswer, ChoiceAnswer, ClassificationAnswer, ClassificationAnswers, ClassificationProviderResponse,
    ClassificationRequest, Question, ScoreAnswer,
};
use crate::ai::config::TypeSafe;
use crate::ai::error::ProviderError;
use crate::ai::message::{AttachmentSource, Usage};
use crate::ai::provider::ClassificationProvider;
use crate::http::client;
use crate::{Error, Result};

pub(crate) struct TypeSafeProvider {
    name: String,
    config: TypeSafe,
}

impl TypeSafeProvider {
    pub(crate) fn new(name: &str, config: TypeSafe) -> Self {
        Self {
            name: name.to_owned(),
            config,
        }
    }

    fn api_key(&self) -> Result<&str> {
        self.config.api_key.as_deref().filter(|k| !k.is_empty()).ok_or_else(|| {
            Error::msg(format!(
                "AI provider `{}` has no `TYPESAFE_API_KEY` configured",
                self.name
            ))
        })
    }

    fn evaluate_endpoint(&self) -> String {
        let base = self.config.base_url.trim_end_matches('/');
        format!("{base}/evaluate")
    }
}

impl ClassificationProvider for TypeSafeProvider {
    fn classify<'a>(
        &'a self,
        request: &'a ClassificationRequest,
    ) -> BoxFuture<'a, Result<ClassificationProviderResponse>> {
        Box::pin(async move {
            let api_key = self.api_key()?;
            let body = encode_evaluate_body(&self.name, request)?;
            send_evaluate_request(
                &self.name,
                &self.evaluate_endpoint(),
                api_key,
                &self.config.headers,
                request,
                body,
            )
            .await
        })
    }
}

/// Send an `/evaluate` JSON payload with bearer auth and parse the classification response.
pub(crate) async fn send_evaluate_request(
    provider: &str,
    endpoint: &str,
    api_key: &str,
    provider_headers: &BTreeMap<String, String>,
    request: &ClassificationRequest,
    body: Value,
) -> Result<ClassificationProviderResponse> {
    let mut req = client::post(endpoint)
        .header("authorization", format!("Bearer {api_key}"))
        .json(body);
    for (name, value) in provider_headers {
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
        return Err(map_http_error(provider, &response));
    }

    let payload: Value = response.json().map_err(|error| {
        Error::from(ProviderError::new(
            provider,
            Some(response.status().as_u16()),
            format!("invalid classification response JSON: {error}"),
            false,
        ))
    })?;

    parse_classification_response(provider, &request.model, &request.questions, &payload)
}

/// Build a Jev / Cloudflare Clef-2 `/v1/evaluate` JSON request body.
pub(crate) fn encode_evaluate_body(provider: &str, request: &ClassificationRequest) -> Result<Value> {
    let mut body = request.provider_options.clone();
    body.insert("model".into(), json!(request.model));

    let state = request
        .input
        .state_value()
        .unwrap_or_else(|| Value::String(String::new()));
    body.insert("state".into(), state);

    let attachments = request.input.attachments();
    if !attachments.is_empty() {
        if attachments.len() > 32 {
            return Err(Error::from(ProviderError::new(
                provider,
                None,
                format!(
                    "AI provider `{provider}` accepts at most 32 images per classification request (got {})",
                    attachments.len()
                ),
                false,
            )));
        }
        let mut images = Vec::with_capacity(attachments.len());
        for attachment in attachments {
            if !attachment.media_type.starts_with("image/") {
                return Err(Error::from(ProviderError::new(
                    provider,
                    None,
                    format!(
                        "AI provider `{provider}` only supports image attachments for classification (got `{}`)",
                        attachment.media_type
                    ),
                    false,
                )));
            }
            match &attachment.source {
                AttachmentSource::Base64 { data } => {
                    images.push(Value::String(format!("data:{};base64,{data}", attachment.media_type)));
                }
                AttachmentSource::Url { url } => {
                    images.push(Value::String(url.clone()));
                }
                AttachmentSource::Path { .. } | AttachmentSource::Storage { .. } | AttachmentSource::Upload { .. } => {
                    return Err(Error::msg("classification attachment was not resolved before encoding"));
                }
            }
        }
        body.insert("images".into(), Value::Array(images));
    }

    body.insert("questions".into(), encode_questions(&request.questions));
    Ok(Value::Object(body))
}

/// Encode `questions` into the standard System One `questions` JSON map (`noul`, `choice`, `score`).
pub(crate) fn encode_questions(questions: &[(String, Question)]) -> Value {
    let mut map = Map::new();
    for (key, question) in questions {
        let entry = match question {
            Question::Boolean {
                instructions,
                true_description,
                false_description,
            } => {
                let mut q = Map::new();
                q.insert("type".into(), json!("noul"));
                q.insert("instructions".into(), json!(instructions));
                if true_description.is_some() || false_description.is_some() {
                    let mut criteria = Map::new();
                    if let Some(desc) = true_description {
                        criteria.insert("true".into(), json!(desc));
                    }
                    if let Some(desc) = false_description {
                        criteria.insert("false".into(), json!(desc));
                    }
                    q.insert("criteria".into(), Value::Object(criteria));
                }
                Value::Object(q)
            }
            Question::Choice { instructions, options } => {
                let mut criteria = Map::new();
                for option in options {
                    criteria.insert(
                        option.key.clone(),
                        json!(option.description.as_deref().unwrap_or(option.key.as_str())),
                    );
                }
                json!({
                    "type": "choice",
                    "instructions": instructions,
                    "criteria": criteria,
                })
            }
            Question::Score { instructions, levels } => {
                json!({
                    "type": "score",
                    "instructions": instructions,
                    "criteria": levels,
                })
            }
        };
        map.insert(key.clone(), entry);
    }
    Value::Object(map)
}

/// Parse a classification response payload from Cloudflare Clef 2, TypeSafe Jev, or Gemini
/// Decisions API.
pub(crate) fn parse_classification_response(
    provider: &str,
    requested_model: &str,
    questions: &[(String, Question)],
    payload: &Value,
) -> Result<ClassificationProviderResponse> {
    let answers_obj = payload.get("answers").and_then(Value::as_object).ok_or_else(|| {
        Error::from(ProviderError::new(
            provider,
            None,
            "classification response missing `answers` object",
            false,
        ))
    })?;

    let mut parsed = ClassificationAnswers::new();

    for (key, question) in questions {
        let raw = answers_obj.get(key).ok_or_else(|| {
            Error::from(ProviderError::new(
                provider,
                None,
                format!("classification response missing answer for question `{key}`"),
                false,
            ))
        })?;

        let answer = match question {
            Question::Boolean { .. } => parse_boolean_answer(provider, key, raw)?,
            Question::Choice { .. } => parse_choice_answer(provider, key, raw)?,
            Question::Score { levels, .. } => parse_score_answer(provider, key, levels, raw)?,
        };
        parsed.insert(key.clone(), answer);
    }

    let usage_obj = payload.get("usage");
    let input_tokens = usage_obj
        .and_then(|u| {
            u.get("input_tokens")
                .or_else(|| u.get("total_input_tokens"))
                .or_else(|| u.get("prompt_tokens"))
                .or_else(|| u.get("total_tokens"))
        })
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let output_tokens = usage_obj
        .and_then(|u| u.get("output_tokens").or_else(|| u.get("total_output_tokens")))
        .and_then(Value::as_u64)
        .unwrap_or(0);

    let model = payload
        .get("model")
        .and_then(Value::as_str)
        .filter(|m| !m.is_empty())
        .unwrap_or(requested_model)
        .to_owned();

    Ok(ClassificationProviderResponse {
        answers: parsed,
        usage: Usage {
            input_tokens,
            output_tokens,
            ..Usage::default()
        },
        model,
    })
}

fn parse_boolean_answer(provider: &str, key: &str, raw: &Value) -> Result<ClassificationAnswer> {
    let probability = raw
        .get("noul")
        .or_else(|| raw.get("probability"))
        .or_else(|| raw.get("value"))
        .and_then(Value::as_f64)
        .ok_or_else(|| {
            Error::from(ProviderError::new(
                provider,
                None,
                format!("boolean answer `{key}` missing numeric `noul` / `probability` field"),
                false,
            ))
        })?;
    let confidence = raw.get("confidence").and_then(Value::as_f64);
    Ok(ClassificationAnswer::Boolean(BooleanAnswer::new(
        probability,
        confidence,
    )))
}

fn parse_choice_answer(provider: &str, key: &str, raw: &Value) -> Result<ClassificationAnswer> {
    let choice = raw
        .get("choice")
        .or_else(|| raw.get("value"))
        .and_then(Value::as_str)
        .ok_or_else(|| {
            Error::from(ProviderError::new(
                provider,
                None,
                format!("choice answer `{key}` missing string `choice` field"),
                false,
            ))
        })?
        .to_owned();

    let mut probabilities = BTreeMap::new();
    if let Some(obj) = raw.get("probabilities").and_then(Value::as_object) {
        for (option, value) in obj {
            if let Some(p) = value.as_f64() {
                probabilities.insert(option.clone(), p);
            }
        }
    }

    let probability = probabilities
        .get(&choice)
        .copied()
        .or_else(|| raw.get("probability").and_then(Value::as_f64))
        .unwrap_or(0.0);
    let confidence = raw.get("confidence").and_then(Value::as_f64).unwrap_or(probability);

    Ok(ClassificationAnswer::Choice(ChoiceAnswer {
        choice,
        probability,
        confidence,
        probabilities,
    }))
}

fn parse_score_answer(
    provider: &str,
    key: &str,
    requested_levels: &[String],
    raw: &Value,
) -> Result<ClassificationAnswer> {
    let score = raw
        .get("score")
        .or_else(|| raw.get("value"))
        .and_then(Value::as_f64)
        .ok_or_else(|| {
            Error::from(ProviderError::new(
                provider,
                None,
                format!("score answer `{key}` missing numeric `score` field"),
                false,
            ))
        })?;

    let probabilities = parse_indexed_f64_list(raw.get("probabilities"), requested_levels);
    let legend = parse_indexed_string_list(raw.get("legend"), requested_levels);
    let confidence = raw
        .get("confidence")
        .and_then(Value::as_f64)
        .unwrap_or_else(|| probabilities.iter().copied().fold(0.0_f64, f64::max));

    Ok(ClassificationAnswer::Score(ScoreAnswer {
        score,
        confidence,
        probabilities,
        legend,
    }))
}

fn parse_indexed_f64_list(value: Option<&Value>, requested_levels: &[String]) -> Vec<f64> {
    let Some(value) = value else {
        return Vec::new();
    };
    if let Some(array) = value.as_array() {
        return array.iter().filter_map(Value::as_f64).collect();
    }
    if let Some(obj) = value.as_object() {
        // Cloudflare Clef 2 keys score probabilities by zero-based string index ("0", "1", "2").
        let mut indexed: Vec<(usize, f64)> = obj
            .iter()
            .filter_map(|(k, v)| Some((k.parse::<usize>().ok()?, v.as_f64()?)))
            .collect();
        if !indexed.is_empty() {
            indexed.sort_by_key(|(idx, _)| *idx);
            return indexed.into_iter().map(|(_, p)| p).collect();
        }
        // Fallback: some providers key probabilities by level label.
        if !requested_levels.is_empty() {
            let by_label: Vec<f64> = requested_levels
                .iter()
                .filter_map(|label| obj.get(label).and_then(Value::as_f64))
                .collect();
            if by_label.len() == requested_levels.len() {
                return by_label;
            }
        }
    }
    Vec::new()
}

fn parse_indexed_string_list(value: Option<&Value>, requested_levels: &[String]) -> Vec<String> {
    let Some(value) = value else {
        return requested_levels.to_vec();
    };
    if let Some(array) = value.as_array() {
        let items: Vec<String> = array.iter().filter_map(Value::as_str).map(str::to_owned).collect();
        if !items.is_empty() {
            return items;
        }
    }
    if let Some(obj) = value.as_object() {
        let mut indexed: Vec<(usize, String)> = obj
            .iter()
            .filter_map(|(k, v)| Some((k.parse::<usize>().ok()?, v.as_str()?.to_owned())))
            .collect();
        if !indexed.is_empty() {
            indexed.sort_by_key(|(idx, _)| *idx);
            return indexed.into_iter().map(|(_, s)| s).collect();
        }
    }
    requested_levels.to_vec()
}
