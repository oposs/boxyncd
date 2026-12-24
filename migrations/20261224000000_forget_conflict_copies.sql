-- Up to 0.11 a conflict copy was recorded with the ID of the Box file it was
-- downloaded from. Nothing on Box is at the path of the copy, so a sync would
-- delete the copy as "deleted on Box". Without its row a copy is a new local
-- file. A copy that is on Box under its own name is recorded again by the next
-- full sync. Rows of files in the local trash stay: they time its cleanup.
DELETE FROM sync_entries
WHERE entry_type = 'file' AND trashed_at IS NULL
-- The file name, not a folder above it.
AND substr(relative_path, length(rtrim(relative_path, replace(relative_path, '/', ''))) + 1)
    GLOB '* (Conflicted Copy [0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9] [0-9][0-9]-[0-9][0-9]-[0-9][0-9])*';

-- The local version of such a conflict was recorded as synced, so a later Box
-- version would replace it although it never went to Box. No file has these
-- checksums, so both versions are compared again. The row stays: a root that
-- tracks nothing else must still be suspended when its folder is not mounted.
-- A failed action turned the status into 'error'.
UPDATE sync_entries
SET local_sha1 = '', remote_sha1 = '', last_sync_at = '1970-01-01T00:00:00+00:00'
WHERE entry_type = 'file' AND trashed_at IS NULL
AND sync_status IN ('conflict', 'error') AND local_sha1 IS NOT remote_sha1;
