use std::sync::{Arc, Mutex};

use axum::body::Bytes;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use laravel::Application;
use laravel::config::Env;
#[cfg(target_arch = "wasm32")]
use laravel::config::mail::Ses;
use laravel::config::mail::{MailerConfig, Resend};
use laravel::http::client;
use laravel::mail::{self, Address, Attachment, Mailable, Message, resend};
use laravel::notification;
use laravel::notification::{Receives, ReceivesMail};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
#[cfg(target_arch = "wasm32")]
use sha2::{Digest as _, Sha256};

#[derive(Clone, Debug)]
struct CapturedRequest {
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl CapturedRequest {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

async fn spawn_mock_server(router: axum::Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback mock server");
    let addr = listener.local_addr().expect("mock local_addr");
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (format!("http://{addr}"), handle)
}

fn base_app() -> laravel::foundation::ApplicationBuilder {
    Application::configure().replace_env(Env::from_iter([
        ("APP_NAME", "Acme"),
        ("MAIL_FROM_ADDRESS", "no-reply@acme.test"),
        ("MAIL_FROM_NAME", "Acme"),
    ]))
}

#[tokio::test]
async fn mail_fake_records_sent_emails_and_attachments() {
    let app = base_app().create();

    app.scope(async || {
        let fake = mail::fake();

        mail::to(("alice@example.com", "Alice"))
            .cc("cc@example.com")
            .bcc("bcc@example.com")
            .send(
                Message::new()
                    .subject("Welcome to WASI")
                    .html("<p>Hello Alice</p>")
                    .text("Hello Alice")
                    .tag("category", "onboarding")
                    .header("X-Custom", "d4")
                    .attach(Attachment::from_bytes(b"pdf-bytes".to_vec(), "welcome.pdf")),
            )
            .await
            .expect("send via mail fake");

        fake.assert_sent_times::<Message>(1);
        fake.assert_sent_where::<Message>(|sent| {
            sent.has_to("alice@example.com")
                && sent.has_cc("cc@example.com")
                && sent.has_bcc("bcc@example.com")
                && sent.subject() == "Welcome to WASI"
                && sent.attachments().len() == 1
                && sent.attachments()[0].file_name() == "welcome.pdf"
        });
    })
    .await;
}

#[tokio::test]
async fn log_mailer_sends_without_network() {
    let app = base_app()
        .with_config(|config, _| {
            config.mail.add_mailer("log", MailerConfig::Log);
            config.mail.default = "log".into();
        })
        .create();

    app.scope(async || {
        let sent = mail::to("dev@example.com")
            .send(Message::new().subject("Log test").text("Body"))
            .await
            .expect("log mailer send");
        assert!(sent.id().is_none());
    })
    .await;
}

#[tokio::test]
async fn resend_transport_sends_real_http_request_to_mock_server() {
    let captured: Arc<Mutex<Vec<CapturedRequest>>> = Arc::default();
    let captured_clone = Arc::clone(&captured);

    let router = axum::Router::new().route(
        "/emails",
        post(move |headers: HeaderMap, body: Bytes| {
            let captured = Arc::clone(&captured_clone);
            async move {
                let header_list = headers
                    .iter()
                    .map(|(k, v)| (k.as_str().to_owned(), v.to_str().unwrap_or("").to_owned()))
                    .collect();
                captured.lock().unwrap().push(CapturedRequest {
                    headers: header_list,
                    body: body.to_vec(),
                });
                (StatusCode::OK, axum::Json(json!({ "id": "re_msg_42" })))
            }
        }),
    );

    let (base_url, server) = spawn_mock_server(router).await;

    let app = base_app()
        .with_config(move |config, _| {
            config
                .mail
                .add_mailer("resend", Resend::new("re_test_secret").endpoint(base_url));
            config.mail.default = "resend".into();
        })
        .create();

    app.scope(async || {
        let sent = mail::to("bob@example.com")
            .send(
                Message::new()
                    .subject("Resend D4")
                    .html("<p>Hi Bob</p>")
                    .text("Hi Bob")
                    .tag("env", "wasi")
                    .with(resend::Topic::new("updates"))
                    .attach(Attachment::from_bytes(b"hello-att".to_vec(), "note.txt")),
            )
            .await
            .expect("resend HTTP send");

        assert_eq!(sent.id(), Some("re_msg_42"));
    })
    .await;

    server.abort();

    let requests = captured.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].header("authorization"), Some("Bearer re_test_secret"));
    assert!(requests[0].header("idempotency-key").is_some());

    let payload: Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(payload["to"], json!(["bob@example.com"]));
    assert_eq!(payload["subject"], json!("Resend D4"));
    assert_eq!(payload["html"], json!("<p>Hi Bob</p>"));
    assert_eq!(payload["text"], json!("Hi Bob"));
    assert_eq!(payload["topic_id"], json!("updates"));
    assert_eq!(payload["tags"], json!([{ "name": "env", "value": "wasi" }]));
    assert_eq!(payload["attachments"][0]["filename"], json!("note.txt"));
    assert_eq!(
        payload["attachments"][0]["content"],
        json!(STANDARD.encode(b"hello-att"))
    );
}

#[tokio::test]
async fn resend_transport_surfaces_http_rejection_and_failover_recovers() {
    let router = axum::Router::new().route(
        "/emails",
        post(|| async {
            (
                StatusCode::UNPROCESSABLE_ENTITY,
                axum::Json(json!({ "message": "Invalid recipient domain" })),
            )
        }),
    );

    let (base_url, server) = spawn_mock_server(router).await;

    let app = base_app()
        .with_config(move |config, _| {
            config
                .mail
                .add_mailer("resend", Resend::new("re_test_secret").endpoint(base_url));
            config.mail.add_mailer("log", MailerConfig::Log);
            config
                .mail
                .add_mailer("resilient", MailerConfig::failover(["resend", "log"]));
            config.mail.default = "resend".into();
        })
        .create();

    app.scope(async || {
        let err = mail::to("bad@example.com")
            .send(Message::new().subject("Fail").text("Oops"))
            .await
            .expect_err("422 should fail");
        assert!(
            err.to_string().contains("Invalid recipient domain"),
            "unexpected error: {err}"
        );

        let sent = mail::mailer("resilient")
            .to("ok@example.com")
            .send(Message::new().subject("Fallback").text("Recovered"))
            .await
            .expect("failover to log should succeed");
        assert!(sent.id().is_none());
    })
    .await;

    server.abort();
}

#[cfg(target_arch = "wasm32")]
#[tokio::test]
async fn ses_http_transport_signs_sigv4_and_sends_raw_mime_to_mock_server() {
    let captured: Arc<Mutex<Vec<CapturedRequest>>> = Arc::default();
    let captured_clone = Arc::clone(&captured);

    let router = axum::Router::new().route(
        "/v2/email/outbound-emails",
        post(move |headers: HeaderMap, body: Bytes| {
            let captured = Arc::clone(&captured_clone);
            async move {
                let header_list = headers
                    .iter()
                    .map(|(k, v)| (k.as_str().to_owned(), v.to_str().unwrap_or("").to_owned()))
                    .collect();
                captured.lock().unwrap().push(CapturedRequest {
                    headers: header_list,
                    body: body.to_vec(),
                });
                (StatusCode::OK, axum::Json(json!({ "MessageId": "ses_msg_99" })))
            }
        }),
    );

    let (base_url, server) = spawn_mock_server(router).await;

    let app = base_app()
        .with_config(move |config, _| {
            let mut ses = Ses::new()
                .region("us-west-2")
                .endpoint(base_url)
                .credentials("AKIAEXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
                .configuration_set("transactional");
            ses.credentials.as_mut().unwrap().token = Some("session-tok-1".into());
            config.mail.add_mailer("ses", ses);
            config.mail.default = "ses".into();
        })
        .create();

    app.scope(async || {
        let sent = mail::to("carol@example.com")
            .cc("audit@example.com")
            .send(
                Message::new()
                    .subject("SES SigV4 D4")
                    .text("Plain SES body")
                    .tag("campaign", "launch")
                    .attach(Attachment::from_bytes(b"ses-file".to_vec(), "report.txt")),
            )
            .await
            .expect("SES HTTP send");

        assert_eq!(sent.id(), Some("ses_msg_99"));
    })
    .await;

    server.abort();

    let requests = captured.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let req = &requests[0];

    let expected_hash = hex::encode(Sha256::digest(&req.body));
    assert_eq!(req.header("x-amz-content-sha256"), Some(expected_hash.as_str()));
    assert_eq!(req.header("x-amz-security-token"), Some("session-tok-1"));
    let amz_date = req.header("x-amz-date").expect("x-amz-date header");
    assert_eq!(amz_date.len(), 16);
    let auth = req.header("authorization").expect("authorization header");
    assert!(
        auth.starts_with(&format!(
            "AWS4-HMAC-SHA256 Credential=AKIAEXAMPLE/{}/us-west-2/ses/aws4_request, SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date;x-amz-security-token, Signature=",
            &amz_date[..8]
        )),
        "unexpected Authorization header: {auth}"
    );

    let payload: Value = serde_json::from_slice(&req.body).unwrap();
    assert_eq!(payload["FromEmailAddress"], json!("no-reply@acme.test"));
    assert_eq!(payload["Destination"]["ToAddresses"], json!(["carol@example.com"]));
    assert_eq!(payload["Destination"]["CcAddresses"], json!(["audit@example.com"]));
    assert_eq!(payload["ConfigurationSetName"], json!("transactional"));
    assert_eq!(payload["EmailTags"], json!([{ "Name": "campaign", "Value": "launch" }]));

    let raw_b64 = payload["Content"]["Raw"]["Data"].as_str().unwrap();
    let raw_mime = String::from_utf8_lossy(&STANDARD.decode(raw_b64).unwrap()).into_owned();
    assert!(
        raw_mime.contains("SES SigV4 D4"),
        "raw MIME missing subject: {raw_mime}"
    );
    assert!(raw_mime.contains("Plain SES body"), "raw MIME missing body: {raw_mime}");
    assert!(
        raw_mime.contains("report.txt"),
        "raw MIME missing attachment: {raw_mime}"
    );
}

#[cfg(target_arch = "wasm32")]
#[tokio::test]
async fn ses_http_transport_surfaces_http_rejection_message() {
    let router = axum::Router::new().route(
        "/v2/email/outbound-emails",
        post(|| async {
            (
                StatusCode::BAD_REQUEST,
                axum::Json(json!({ "message": "Email address is not verified." })),
            )
        }),
    );
    let (base_url, server) = spawn_mock_server(router).await;

    let app = base_app()
        .with_config(move |config, _| {
            let ses = Ses::new()
                .region("us-east-1")
                .endpoint(base_url)
                .credentials("AKIAEXAMPLE", "secret");
            config.mail.add_mailer("ses", ses);
            config.mail.default = "ses".into();
        })
        .create();

    app.scope(async || {
        let err = mail::to("unverified@example.com")
            .send(Message::new().subject("Reject").text("Hi"))
            .await
            .expect_err("400 should fail");
        assert!(
            err.to_string().contains("Email address is not verified."),
            "unexpected error: {err}"
        );
    })
    .await;

    server.abort();
}

#[cfg(target_arch = "wasm32")]
#[tokio::test]
async fn ses_http_transport_requires_region_and_credentials() {
    let app = base_app()
        .with_config(|config, _| {
            config.mail.add_mailer("ses_no_region", Ses::new());
            config.mail.add_mailer("ses_no_creds", Ses::new().region("us-east-1"));
        })
        .create();

    app.scope(async || {
        let err = mail::mailer("ses_no_region")
            .to("a@example.com")
            .send(Message::new().text("Hi"))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("no AWS region"), "{err}");

        let err = mail::mailer("ses_no_creds")
            .to("a@example.com")
            .send(Message::new().text("Hi"))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("no AWS credentials"), "{err}");
    })
    .await;
}

struct NotifiableUser {
    name: String,
    email: String,
    webhook: String,
}

impl ReceivesMail for NotifiableUser {
    fn mail_address(&self) -> Option<Address> {
        Some(Address::new(&self.email).with_name(&self.name))
    }
}

#[derive(Clone, Copy)]
struct WebhookChannel;

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct WebhookPayload {
    text: String,
}

impl Receives<WebhookChannel> for NotifiableUser {
    fn route(&self) -> Option<String> {
        Some(self.webhook.clone())
    }
}

#[notification::channel(name = "webhook")]
impl WebhookChannel {
    async fn send(url: String, message: WebhookPayload) -> laravel::Result<()> {
        client::post(url).json(&message).ensure_successful().await?;
        Ok(())
    }
}

struct AlertNotification {
    message: String,
}

#[notification]
impl AlertNotification {
    fn mail(&self, user: &NotifiableUser) -> laravel::Result<impl Mailable> {
        Ok(Message::new()
            .subject(format!("Alert for {}", user.name))
            .text(&self.message))
    }

    #[via(WebhookChannel)]
    fn webhook(&self, user: &NotifiableUser) -> laravel::Result<WebhookPayload> {
        Ok(WebhookPayload {
            text: format!("{}: {}", user.name, self.message),
        })
    }
}

#[tokio::test]
async fn notification_fake_and_real_http_delivery_work_on_wasm() {
    let webhooks: Arc<Mutex<Vec<Value>>> = Arc::default();
    let emails: Arc<Mutex<Vec<Value>>> = Arc::default();
    let webhooks_clone = Arc::clone(&webhooks);
    let emails_clone = Arc::clone(&emails);

    let router = axum::Router::new()
        .route(
            "/emails",
            post(move |axum::Json(body): axum::Json<Value>| {
                let emails = Arc::clone(&emails_clone);
                async move {
                    emails.lock().unwrap().push(body);
                    (StatusCode::OK, axum::Json(json!({ "id": "re_notif_1" })))
                }
            }),
        )
        .route(
            "/hook",
            post(move |axum::Json(body): axum::Json<Value>| {
                let webhooks = Arc::clone(&webhooks_clone);
                async move {
                    webhooks.lock().unwrap().push(body);
                    StatusCode::OK
                }
            }),
        );

    let (base_url, server) = spawn_mock_server(router).await;
    let hook_url = format!("{base_url}/hook");

    let app = base_app()
        .with_config(move |config, _| {
            config
                .mail
                .add_mailer("resend", Resend::new("re_notif_key").endpoint(base_url));
            config.mail.default = "resend".into();
        })
        .create();

    let user = NotifiableUser {
        name: "Dana".into(),
        email: "dana@example.com".into(),
        webhook: hook_url,
    };

    // 1. Fake notification verification
    app.scope(async || {
        let fake = notification::fake();
        notification::to(&user)
            .send(AlertNotification {
                message: "Disk 90%".into(),
            })
            .await
            .expect("fake notification send");
        fake.assert_sent_times::<AlertNotification>(1);
    })
    .await;

    // 2. Real HTTP delivery across both Resend mail + custom webhook channel
    app.scope(async || {
        notification::to(&user)
            .send(AlertNotification {
                message: "Service restored".into(),
            })
            .await
            .expect("real HTTP notification send");
    })
    .await;

    server.abort();

    assert_eq!(emails.lock().unwrap().len(), 1);
    assert_eq!(emails.lock().unwrap()[0]["subject"], json!("Alert for Dana"));
    assert_eq!(webhooks.lock().unwrap().len(), 1);
    assert_eq!(webhooks.lock().unwrap()[0]["text"], json!("Dana: Service restored"));
}
