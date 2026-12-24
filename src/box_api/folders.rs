use anyhow::{Context, Result};
use reqwest::Method;

use super::client::BoxClient;
use super::types::{BoxFolder, BoxItem, CreateFolderRequest, FolderItems, ParentRef};

/// Fields to request for folder item listings.
const ITEM_FIELDS: &str = "type,id,name,etag,size,sha1,modified_at,content_modified_at,parent";

impl BoxClient {
    /// List all items in a folder, handling pagination automatically.
    /// Returns all files and subfolders (not recursive — one level only).
    pub async fn list_folder_items(&self, folder_id: &str) -> Result<Vec<BoxItem>> {
        #[cfg(test)]
        if let Some(folders) = self.test_folders.lock().unwrap().as_ref() {
            return folders
                .get(folder_id)
                .cloned()
                .with_context(|| format!("no test folder {folder_id}"));
        }

        let mut all_items = Vec::new();
        let mut marker: Option<String> = None;
        let limit = "1000";

        loop {
            let mut params = vec![
                ("fields", ITEM_FIELDS),
                ("limit", limit),
                ("usemarker", "true"),
            ];
            if let Some(ref m) = marker {
                params.push(("marker", m.as_str()));
            }

            let resp = self
                .api_request(Method::GET, &format!("/folders/{folder_id}/items"))
                .query(&params)
                .send()
                .await
                .with_context(|| format!("Failed to list folder {folder_id}"))?;

            let page: FolderItems = resp
                .json()
                .await
                .context("Failed to parse folder items response")?;

            all_items.extend(page.entries);

            match page.next_marker {
                Some(ref m) if !m.is_empty() => marker = Some(m.clone()),
                _ => break,
            }
        }

        Ok(all_items)
    }

    /// Create a new folder.
    pub async fn create_folder(&self, name: &str, parent_id: &str) -> Result<BoxFolder> {
        #[cfg(test)]
        if self
            .test_refused_folders
            .lock()
            .unwrap()
            .iter()
            .any(|n| n == name)
        {
            anyhow::bail!("test: Box refuses the folder {name}");
        }
        #[cfg(test)]
        if self.test_write(format!("create folder {name} in {parent_id}")) {
            return Ok(serde_json::from_value(
                serde_json::json!({"id": format!("new-{name}"), "name": name}),
            )?);
        }

        let body = CreateFolderRequest {
            name: name.to_string(),
            parent: ParentRef {
                id: parent_id.to_string(),
            },
        };

        let resp = self
            .api_request(Method::POST, "/folders")
            .json(&body)
            .send()
            .await
            .with_context(|| format!("Failed to create folder {name} in {parent_id}"))?;

        if resp.status() == reqwest::StatusCode::CONFLICT {
            anyhow::bail!("Folder '{name}' already exists in parent {parent_id}");
        }

        resp.json()
            .await
            .context("Failed to parse create folder response")
    }

    /// GET /folders/{id}?fields=id,name — returns folder metadata.
    pub async fn get_folder_info(&self, folder_id: &str) -> Result<BoxFolder> {
        #[cfg(test)]
        if let Some(infos) = self.test_folder_info.lock().unwrap().as_ref() {
            if let Some(during) = self.test_during.lock().unwrap().as_mut() {
                during(&format!("folder {folder_id}"));
            }
            self.test_reads
                .lock()
                .unwrap()
                .push(format!("folder {folder_id}"));
            return infos
                .get(folder_id)
                .cloned()
                .with_context(|| format!("no test folder info {folder_id}"));
        }

        let resp = self
            .api_request(Method::GET, &format!("/folders/{folder_id}"))
            .query(&[(
                "fields",
                "id,name,type,etag,parent,item_status,path_collection",
            )])
            .send()
            .await
            .with_context(|| format!("Failed to get folder info for {folder_id}"))?;

        resp.json()
            .await
            .with_context(|| format!("Failed to parse folder info for {folder_id}"))
    }

    /// Delete an empty folder. Box refuses a folder that still holds items
    /// (error code `folder_not_empty`), so a two-way root never deletes a
    /// folder together with its content. Only the folders an upload-only root
    /// skips go with their content, see [`Self::delete_folder_recursive`].
    ///
    /// Sent without `If-Match`: a folder's etag changes whenever its children
    /// change, so a stored one is stale as soon as the children are deleted.
    pub async fn delete_folder(&self, folder_id: &str) -> Result<()> {
        #[cfg(test)]
        if self.test_write(format!("delete folder {folder_id}")) {
            return Ok(());
        }

        let resp = self
            .api_request(Method::DELETE, &format!("/folders/{folder_id}"))
            .send()
            .await
            .with_context(|| format!("Failed to delete folder {folder_id}"))?;

        super::client::delete_response(resp, &format!("Folder {folder_id} was modified")).await
    }

    /// Delete a folder together with everything in it. Only for upload-only
    /// roots, where the local folder is the master and changes on Box are
    /// undone. Two-way roots use [`Self::delete_folder`].
    pub async fn delete_folder_recursive(&self, folder_id: &str) -> Result<()> {
        let resp = self
            .api_request(Method::DELETE, &format!("/folders/{folder_id}"))
            .query(&[("recursive", "true")])
            .send()
            .await
            .with_context(|| format!("Failed to delete folder {folder_id} with its content"))?;

        super::client::delete_response(resp, &format!("Folder {folder_id} was modified")).await
    }
}
