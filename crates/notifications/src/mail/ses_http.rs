//! Sends email through Amazon SESv2's `POST /v2/email/outbound-emails` REST API using AWS
//! Signature Version 4 over [`crate::http::client::Client`], so SES works on Wasm (`wasm32-wasip2`
//! and Cloudflare Workers) without `aws-sdk-sesv2`.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::LazyLock;
use std::time::{Duration, SystemTime};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use hmac::{Hmac, KeyInit, Mac};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::{Email, SentMessage, Transport};
use crate::config::mail::Ses;
use crate::http::client::{self, Client};
use crate::queue::delivery::Rejection;
use crate::{Error, Result};

const SERVICE: &str = "ses";
const CONTENT_TYPE: &str = "application/json";
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);

/// Characters that AWS SigV4 leaves unencoded (`A-Z a-z 0-9 - _ . ~`).
const UNRESERVED: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'_').remove(b'.').remove(b'~');

static CLIENT: LazyLock<Client> = LazyLock::new(Client::for_provider);

/// Sends email with SESv2's `SendEmail` HTTP API as raw MIME, signed with AWS SigV4.
pub(super) struct SesHttpTransport {
    settings: Ses,
}

impl SesHttpTransport {
    #[cfg_attr(not(target_arch = "wasm32"), expect(dead_code))]
    pub(super) const fn new(settings: Ses) -> Self {
        Self { settings }
    }
}

impl Transport for SesHttpTransport {
    async fn send(&self, email: &Email) -> Result<SentMessage> {
        if email.html().is_none() && email.text().is_none() {
            return Err(crate::error::fail("SES needs an `html` or `text` body"));
        }

        let region = self
            .settings
            .region
            .as_deref()
            .filter(|region| !region.is_empty())
            .ok_or_else(|| {
                crate::error::fail("the SES mailer has no AWS region; set `AWS_DEFAULT_REGION` or `Ses::region`")
            })?;

        let credentials = self
            .settings
            .credentials
            .as_ref()
            .filter(|creds| !creds.key.is_empty() && !creds.secret.is_empty())
            .ok_or_else(|| {
                crate::error::fail(
                    "the SES mailer has no AWS credentials; set `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`",
                )
            })?;

        let base = match self.settings.endpoint.as_deref().filter(|ep| !ep.is_empty()) {
            Some(endpoint) => endpoint.to_owned(),
            None => default_endpoint(region),
        };

        let mut url = url::Url::parse(&base)
            .map_err(|error| crate::error::fail(format!("invalid SES endpoint `{base}`: {error}")))?;
        let base_path = url.path().trim_end_matches('/');
        url.set_path(&format!("{base_path}/v2/email/outbound-emails"));

        let body = build_payload(email, self.settings.configuration_set.as_deref()).await?;
        let signed = sign_request(
            &url,
            &body,
            region,
            &credentials.key,
            &credentials.secret,
            credentials.token.as_deref(),
            crate::clock::system_now(),
        )?;

        let mut request = CLIENT
            .post(url.as_str())
            .header("x-amz-date", &signed.amz_date)
            .header("x-amz-content-sha256", &signed.payload_hash)
            .header("authorization", &signed.authorization)
            .body(body, CONTENT_TYPE)
            .timeout(DEFAULT_TIMEOUT);

        if let Some(token) = &signed.security_token {
            request = request.header("x-amz-security-token", token);
        }

        let response = request.send().await.map_err(|error| {
            use crate::error::ErrorInternals as _;

            Error::wrap(error, "couldn't send the email to SES")
        })?;

        if !response.successful() {
            return Err(rejection(response));
        }

        #[derive(Deserialize)]
        struct Output {
            #[serde(rename = "MessageId")]
            message_id: Option<String>,
        }
        let output: Output = response.json()?;

        Ok(output.message_id.map_or_else(SentMessage::default, SentMessage::new))
    }
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct SendEmailRequest<'a> {
    from_email_address: &'a str,
    destination: DestinationPayload<'a>,
    content: ContentPayload,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    email_tags: Vec<TagPayload<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    configuration_set_name: Option<&'a str>,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct DestinationPayload<'a> {
    #[serde(skip_serializing_if = "Vec::is_empty")]
    to_addresses: Vec<&'a str>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    cc_addresses: Vec<&'a str>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    bcc_addresses: Vec<&'a str>,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct ContentPayload {
    raw: RawPayload,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct RawPayload {
    data: String,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct TagPayload<'a> {
    name: &'a str,
    value: &'a str,
}

async fn build_payload(email: &Email, configuration_set: Option<&str>) -> Result<Vec<u8>> {
    let raw_mime = email.to_mime().await?;
    let request = SendEmailRequest {
        from_email_address: email.from().email(),
        destination: DestinationPayload {
            to_addresses: email.to().iter().map(super::Address::email).collect(),
            cc_addresses: email.cc().iter().map(super::Address::email).collect(),
            bcc_addresses: email.bcc().iter().map(super::Address::email).collect(),
        },
        content: ContentPayload {
            raw: RawPayload {
                data: STANDARD.encode(raw_mime),
            },
        },
        email_tags: email
            .tags()
            .iter()
            .map(|(name, value)| TagPayload { name, value })
            .collect(),
        configuration_set_name: configuration_set,
    };

    serde_json::to_vec(&request).map_err(|error| Error::new(500, error))
}

struct SignedHeaders {
    amz_date: String,
    payload_hash: String,
    security_token: Option<String>,
    authorization: String,
}

fn sign_request(
    url: &url::Url,
    body: &[u8],
    region: &str,
    access_key: &str,
    secret_key: &str,
    session_token: Option<&str>,
    now: SystemTime,
) -> Result<SignedHeaders> {
    let timestamp = jiff::Timestamp::try_from(now)
        .map_err(|error| crate::error::fail(format!("invalid system time for SigV4: {error}")))?;
    let amz_date = timestamp.strftime("%Y%m%dT%H%M%SZ").to_string();
    let date_stamp = &amz_date[..8];
    let payload_hash = hex::encode(Sha256::digest(body));

    let mut headers = BTreeMap::new();
    headers.insert("content-type", CONTENT_TYPE.to_owned());
    headers.insert("host", host_header(url));
    headers.insert("x-amz-content-sha256", payload_hash.clone());
    headers.insert("x-amz-date", amz_date.clone());

    let security_token = session_token
        .map(str::trim)
        .filter(|token| !token.is_empty())
        .map(str::to_owned);
    if let Some(token) = &security_token {
        headers.insert("x-amz-security-token", token.clone());
    }

    let signed_header_names = headers.keys().copied().collect::<Vec<_>>().join(";");
    let canonical_uri = encode_canonical_uri(url.path());
    let canonical_query = encode_canonical_query(url);

    let mut canonical_request = format!("POST\n{canonical_uri}\n{canonical_query}\n");
    for (name, value) in &headers {
        let _ = writeln!(canonical_request, "{name}:{value}");
    }
    let _ = write!(canonical_request, "\n{signed_header_names}\n{payload_hash}");

    let scope = format!("{date_stamp}/{region}/{SERVICE}/aws4_request");
    let canonical_hash = hex::encode(Sha256::digest(canonical_request.as_bytes()));
    let string_to_sign = format!("AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{canonical_hash}");

    let k_date = hmac_sha256(format!("AWS4{secret_key}").as_bytes(), date_stamp);
    let k_region = hmac_sha256(&k_date, region);
    let k_service = hmac_sha256(&k_region, SERVICE);
    let k_signing = hmac_sha256(&k_service, "aws4_request");
    let signature = hex::encode(hmac_sha256(&k_signing, &string_to_sign));

    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={access_key}/{scope}, SignedHeaders={signed_header_names}, Signature={signature}"
    );

    Ok(SignedHeaders {
        amz_date,
        payload_hash,
        security_token,
        authorization,
    })
}

fn default_endpoint(region: &str) -> String {
    let suffix = if region.starts_with("cn-") {
        "amazonaws.com.cn"
    } else if region.starts_with("eusc-") {
        "amazonaws.eu"
    } else if region.starts_with("us-isob-") {
        "sc2s.sgov.gov"
    } else if region.starts_with("us-isof-") {
        "csp.hci.ic.gov"
    } else if region.starts_with("us-iso-") {
        "c2s.ic.gov"
    } else if region.starts_with("eu-isoe-") {
        "cloud.adc-e.uk"
    } else {
        "amazonaws.com"
    };
    format!("https://email.{region}.{suffix}")
}

fn host_header(url: &url::Url) -> String {
    let host = url.host_str().unwrap_or_default();
    match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    }
}

fn encode_canonical_uri(path: &str) -> String {
    if path.is_empty() {
        return "/".to_owned();
    }
    path.split('/')
        .map(|segment| utf8_percent_encode(segment, UNRESERVED).to_string())
        .collect::<Vec<_>>()
        .join("/")
}

fn encode_canonical_query(url: &url::Url) -> String {
    let mut pairs: Vec<(String, String)> = url
        .query_pairs()
        .map(|(key, value)| {
            (
                utf8_percent_encode(&key, UNRESERVED).to_string(),
                utf8_percent_encode(&value, UNRESERVED).to_string(),
            )
        })
        .collect();
    pairs.sort();
    pairs
        .into_iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect::<Vec<_>>()
        .join("&")
}

fn hmac_sha256(key: &[u8], data: &str) -> [u8; 32] {
    let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(key).expect("HMAC accepts keys of any size");
    mac.update(data.as_bytes());
    mac.finalize().into_bytes().into()
}

fn rejection(response: client::Response) -> Error {
    let message = response
        .json::<Value>()
        .ok()
        .and_then(|body| {
            body.get("message")
                .or_else(|| body.get("Message"))
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .unwrap_or_else(|| response.text().into_owned());

    Error::new(500, Rejection::new("SES", "email", response, message))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sigv4_signs_ses_outbound_emails_deterministically() {
        let url = url::Url::parse("https://email.us-east-1.amazonaws.com/v2/email/outbound-emails").unwrap();
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000); // 2023-11-14T22:13:20Z
        let body = br#"{"FromEmailAddress":"hi@example.com"}"#;

        let signed = sign_request(
            &url,
            body,
            "us-east-1",
            "AKIAEXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            None,
            now,
        )
        .unwrap();

        assert_eq!(signed.amz_date, "20231114T221320Z");
        assert_eq!(signed.payload_hash, hex::encode(Sha256::digest(body)));
        assert!(signed.security_token.is_none());
        assert!(signed.authorization.starts_with(
            "AWS4-HMAC-SHA256 Credential=AKIAEXAMPLE/20231114/us-east-1/ses/aws4_request, SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date, Signature="
        ));
        let sig_hex = signed.authorization.rsplit_once("Signature=").unwrap().1;
        assert_eq!(sig_hex.len(), 64);
        assert!(sig_hex.bytes().all(|b| b.is_ascii_hexdigit()));
    }

    #[test]
    fn sigv4_includes_security_token_when_present() {
        let url = url::Url::parse("http://127.0.0.1:8080/ses/v2/email/outbound-emails?b=2&a=1").unwrap();
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);

        let signed = sign_request(
            &url,
            b"{}",
            "eu-west-1",
            "ASIAEXAMPLE",
            "secret",
            Some("  tok-123  "),
            now,
        )
        .unwrap();

        assert_eq!(signed.security_token.as_deref(), Some("tok-123"));
        assert!(
            signed
                .authorization
                .contains("SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date;x-amz-security-token,")
        );
    }

    #[test]
    fn default_endpoint_uses_partition_dns_suffix() {
        assert_eq!(default_endpoint("us-east-1"), "https://email.us-east-1.amazonaws.com");
        assert_eq!(
            default_endpoint("us-gov-west-1"),
            "https://email.us-gov-west-1.amazonaws.com"
        );
        assert_eq!(
            default_endpoint("eusc-de-east-1"),
            "https://email.eusc-de-east-1.amazonaws.eu"
        );
        assert_eq!(
            default_endpoint("cn-north-1"),
            "https://email.cn-north-1.amazonaws.com.cn"
        );
        assert_eq!(
            default_endpoint("us-iso-east-1"),
            "https://email.us-iso-east-1.c2s.ic.gov"
        );
    }
}
