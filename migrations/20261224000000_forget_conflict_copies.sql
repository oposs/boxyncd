-- Up to 0.11 a conflict copy was recorded with the ID of the Box file it was
-- downloaded from. Nothing on Box is at the path of the copy, so a sync would
-- delete the copy as "deleted on Box". Without its row a copy is a new local
-- file. A copy that is on Box under its own name is recorded again by the next
-- full sync. Rows of files in the local trash stay: they time its cleanup.
DELETE FROM sync_entries
WHERE entry_type = 'file' AND trashed_at IS NULL
AND relative_path GLOB '* (Conflicted Copy [0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9] [0-9][0-9]-[0-9][0-9]-[0-9][0-9])*';

-- The local version of such a conflict was recorded as synced, so a later Box
-- version would replace it although it never went to Box. Without its row both
-- versions are compared again. A failed action turned the status into 'error'.
DELETE FROM sync_entries
WHERE entry_type = 'file' AND trashed_at IS NULL
AND sync_status IN ('conflict', 'error') AND local_sha1 IS NOT remote_sha1;
