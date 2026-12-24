use anyhow::{Context, Result};
use reqwest::Method;

use super::client::BoxClient;

impl BoxClient {
    /// Delete a web link (bookmark) on Box.
    pub async fn delete_web_link(&self, web_link_id: &str) -> Result<()> {
        #[cfg(test)]
        if self.test_write(format!("delete web link {web_link_id}")) {
            return Ok(());
        }

        let resp = self
            .api_request(Method::DELETE, &format!("/web_links/{web_link_id}"))
            .send()
            .await
            .with_context(|| format!("Failed to delete web link {web_link_id}"))?;

        super::client::delete_response(resp, &format!("Web link {web_link_id} was modified")).await
    }
}
