use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use reqwest::{Method, RequestBuilder, Response, StatusCode};

use crate::auth::TokenManager;

use super::types::BoxApiError;

const API_BASE: &str = "https://api.box.com/2.0";
const UPLOAD_BASE: &str = "https://upload.box.com/api/2.0";

pub struct BoxClient {
    http: reqwest::Client,
    token_manager: Arc<TokenManager>,
    /// Folder listings by folder ID that tests use in place of Box.
    #[cfg(test)]
    pub(crate) test_folders:
        std::sync::Mutex<Option<std::collections::HashMap<String, Vec<super::types::BoxItem>>>>,
    /// Folder metadata by folder ID that tests use in place of Box.
    #[cfg(test)]
    pub(crate) test_folder_info:
        std::sync::Mutex<Option<std::collections::HashMap<String, super::types::BoxFolder>>>,
    /// File metadata by file ID that tests use in place of Box.
    #[cfg(test)]
    pub(crate) test_files:
        std::sync::Mutex<Option<std::collections::HashMap<String, super::types::BoxFile>>>,
    /// The metadata requests answered from the two maps above.
    #[cfg(test)]
    pub(crate) test_reads: std::sync::Mutex<Vec<String>>,
    /// With a list here, calls that change Box succeed and are only listed.
    #[cfg(test)]
    pub(crate) test_writes: std::sync::Mutex<Option<Vec<String>>>,
    /// Folder names that a test makes `create_folder` fail for.
    #[cfg(test)]
    pub(crate) test_refused_folders: std::sync::Mutex<Vec<String>>,
    /// Gives the content of a file by its ID in place of Box.
    #[cfg(test)]
    pub(crate) test_content: std::sync::Mutex<Option<TestContent>>,
    /// Runs while a call of `test_reads` or `test_writes` is answered, with
    /// its text.
    #[cfg(test)]
    pub(crate) test_during: std::sync::Mutex<Option<TestDuring>>,
}

#[cfg(test)]
pub(crate) type TestDuring = Box<dyn FnMut(&str) + Send>;

#[cfg(test)]
pub(crate) type TestContent = Box<dyn FnMut(&str) -> Vec<u8> + Send>;

impl BoxClient {
    pub fn new(token_manager: Arc<TokenManager>) -> Self {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(120))
            .connect_timeout(Duration::from_secs(30))
            .build()
            .expect("failed to build HTTP client");

        Self {
            http,
            token_manager,
            #[cfg(test)]
            test_folders: std::sync::Mutex::new(None),
            #[cfg(test)]
            test_folder_info: std::sync::Mutex::new(None),
            #[cfg(test)]
            test_files: std::sync::Mutex::new(None),
            #[cfg(test)]
            test_reads: std::sync::Mutex::new(Vec::new()),
            #[cfg(test)]
            test_writes: std::sync::Mutex::new(None),
            #[cfg(test)]
            test_refused_folders: std::sync::Mutex::new(Vec::new()),
            #[cfg(test)]
            test_content: std::sync::Mutex::new(None),
            #[cfg(test)]
            test_during: std::sync::Mutex::new(None),
        }
    }

    /// List a call that changes Box; false when the test does not stub them.
    #[cfg(test)]
    pub(crate) fn test_write(&self, call: String) -> bool {
        if let Some(during) = self.test_during.lock().unwrap().as_mut() {
            during(&call);
        }
        match self.test_writes.lock().unwrap().as_mut() {
            Some(writes) => {
                writes.push(call);
                true
            }
            None => false,
        }
    }

    /// Build an authenticated request to the Box API (api.box.com).
    pub fn api_request(&self, method: Method, path: &str) -> AuthenticatedRequest<'_> {
        let url = format!("{API_BASE}{path}");
        AuthenticatedRequest {
            client: self,
            builder: self.http.request(method, &url),
        }
    }

    /// Build an authenticated request to the upload endpoint (upload.box.com).
    pub fn upload_request(&self, method: Method, path: &str) -> AuthenticatedRequest<'_> {
        let url = format!("{UPLOAD_BASE}{path}");
        AuthenticatedRequest {
            client: self,
            builder: self.http.request(method, &url),
        }
    }
}

/// Helper that attaches the bearer token and sends with retry logic.
pub struct AuthenticatedRequest<'a> {
    client: &'a BoxClient,
    builder: RequestBuilder,
}

impl<'a> AuthenticatedRequest<'a> {
    pub fn query(mut self, params: &[(&str, &str)]) -> Self {
        self.builder = self.builder.query(params);
        self
    }

    pub fn header(mut self, key: &str, value: &str) -> Self {
        self.builder = self.builder.header(key, value);
        self
    }

    pub fn json<T: serde::Serialize + ?Sized>(mut self, body: &T) -> Self {
        self.builder = self.builder.json(body);
        self
    }

    pub fn body(mut self, body: reqwest::Body) -> Self {
        self.builder = self.builder.body(body);
        self
    }

    pub fn multipart(mut self, form: reqwest::multipart::Form) -> Self {
        self.builder = self.builder.multipart(form);
        self
    }

    /// Send the request with automatic auth and retry on rate-limit (429).
    pub async fn send(self) -> Result<Response> {
        const MAX_RETRIES: u32 = 5;
        let mut builder = self.builder;

        for attempt in 0..=MAX_RETRIES {
            let token = self.client.token_manager.get_access_token().await?;
            // Clone before consuming — succeeds for non-streamed bodies.
            let retry_builder = builder.try_clone();

            let resp = builder
                .bearer_auth(&token)
                .send()
                .await
                .context("HTTP request failed")?;

            match resp.status() {
                s if s.is_success() || s == StatusCode::FOUND => return Ok(resp),

                StatusCode::TOO_MANY_REQUESTS if attempt < MAX_RETRIES => {
                    let retry_after = resp
                        .headers()
                        .get("retry-after")
                        .and_then(|v| v.to_str().ok())
                        .and_then(|v| v.parse::<u64>().ok())
                        .unwrap_or(2);
                    let wait = Duration::from_secs(retry_after) + jitter();
                    tracing::warn!(
                        retry_after,
                        attempt = attempt + 1,
                        "rate limited, waiting {wait:?}"
                    );
                    tokio::time::sleep(wait).await;

                    match retry_builder {
                        Some(b) => {
                            builder = b;
                            continue;
                        }
                        None => {
                            anyhow::bail!("Rate limited — cannot retry request with streamed body")
                        }
                    }
                }

                StatusCode::TOO_MANY_REQUESTS => {
                    anyhow::bail!("Rate limited — exhausted {MAX_RETRIES} retries");
                }

                StatusCode::CONFLICT | StatusCode::PRECONDITION_FAILED => return Ok(resp),

                status => {
                    let body = resp.text().await.unwrap_or_default();
                    let api_err: Option<BoxApiError> = serde_json::from_str(&body).ok();
                    if let Some(err) = api_err {
                        anyhow::bail!("{err}");
                    }
                    anyhow::bail!("Box API error ({status}): {body}");
                }
            }
        }

        unreachable!()
    }
}

impl BoxClient {
    /// GET /users/me — returns the authenticated user's display name.
    pub async fn get_current_user(&self) -> Result<String> {
        let resp = self
            .api_request(Method::GET, "/users/me")
            .query(&[("fields", "name")])
            .send()
            .await
            .context("Failed to fetch current user")?;

        #[derive(serde::Deserialize)]
        struct UserMe {
            name: String,
        }

        let user: UserMe = resp
            .json()
            .await
            .context("Failed to parse /users/me response")?;
        Ok(user.name)
    }
}

fn jitter() -> Duration {
    let ms: u64 = rand::random::<u64>() % 1000;
    Duration::from_millis(ms)
}

/// Read the answer to a DELETE and judge it with [`delete_outcome`].
pub(crate) async fn delete_response(resp: Response, modified_msg: &str) -> Result<()> {
    let status = resp.status();
    let body = if status.is_success() {
        String::new()
    } else {
        resp.text().await.unwrap_or_default()
    };
    delete_outcome(status, &body, modified_msg)
}

/// Judge the answer to a DELETE. `send` hands 409 and 412 back as normal
/// answers; both mean the item was not deleted.
pub(crate) fn delete_outcome(status: StatusCode, body: &str, modified_msg: &str) -> Result<()> {
    match status {
        StatusCode::PRECONDITION_FAILED => anyhow::bail!("{modified_msg}"),
        StatusCode::CONFLICT => match serde_json::from_str::<BoxApiError>(body) {
            Ok(err) => anyhow::bail!("{err}"),
            Err(_) => anyhow::bail!("Box API error (409): {body}"),
        },
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delete_409_is_a_failure_carrying_the_box_message() {
        let body = r#"{"type":"error","status":409,"code":"folder_not_empty","message":"Folder not empty","request_id":"r"}"#;
        let err = delete_outcome(StatusCode::CONFLICT, body, "x").unwrap_err();
        let text = format!("{err:#}");
        assert!(text.contains("Folder not empty"), "{text}");
        assert!(text.contains("folder_not_empty"), "{text}");
    }

    #[test]
    fn delete_409_without_json_body_is_still_a_failure() {
        let err = delete_outcome(StatusCode::CONFLICT, "busy", "x").unwrap_err();
        assert!(format!("{err:#}").contains("409"));
    }

    #[test]
    fn delete_412_is_an_etag_mismatch() {
        let err = delete_outcome(
            StatusCode::PRECONDITION_FAILED,
            "",
            "File 1 was modified (etag mismatch)",
        )
        .unwrap_err();
        assert!(format!("{err:#}").contains("etag mismatch"));
    }

    #[test]
    fn delete_success_is_ok() {
        assert!(delete_outcome(StatusCode::NO_CONTENT, "", "x").is_ok());
    }
}
