-- Since 0.11 the INC/EXC lines of a filter file are read in order and the
-- last matching line decides. A confirmation given under the old reading may
-- select other paths now, so every root must wait for a new confirmation.
UPDATE sync_filter_state SET
    confirmed_rules     = NULL,
    confirmed_key       = NULL,
    confirmed_at        = NULL,
    reported_key        = NULL,
    reported_at         = NULL,
    reported_source_cnf = NULL,
    source_sha256       = NULL;
