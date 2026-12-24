use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Result;
use clap::{Parser, Subcommand};
use sqlx::Row;

use util::path::shell_quote;

mod auth;
mod box_api;
mod config;
mod db;
mod service;
mod sync;
mod util;

#[derive(Parser)]
#[command(
    name = "boxyncd",
    version = concat!(env!("CARGO_PKG_VERSION"), " (", env!("BUILD_DATE"), ")"),
    about = "Bidirectional Box.com file sync daemon"
)]
struct Cli {
    /// Path to config file [default: ~/.config/boxyncd/config.toml]
    #[arg(short, long)]
    config: Option<PathBuf>,

    /// Increase log verbosity (-v, -vv, -vvv)
    #[arg(short, long, action = clap::ArgAction::Count)]
    verbose: u8,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Authenticate with Box.com (opens browser for OAuth)
    Auth,
    /// Start the sync daemon (foreground, for systemd)
    Start,
    /// Show sync status summary
    Status,
    /// Trigger an immediate full sync cycle
    SyncNow,
    /// Validate config, auth, and connectivity; preview sync actions without making changes
    DryRun,
    /// Resume a sync root that was suspended after its local folder vanished.
    Resume {
        /// Which root to resume (path or numeric index). Omit for all suspended roots.
        target: Option<String>,
        /// Re-download everything from Box instead of requiring the local copy
        /// to be fully restored (see docs). Refused if a present file has local edits.
        #[arg(long)]
        from_box: bool,
        /// Upload-only roots: accept the files that are missing locally as
        /// deleted, which deletes them on Box. Needs a target.
        #[arg(long, requires = "target", conflicts_with = "from_box")]
        accept_missing: bool,
    },
    /// Manage the system service
    Service {
        #[command(subcommand)]
        action: ServiceAction,
    },
}

#[derive(Subcommand)]
enum ServiceAction {
    /// Install and enable the system service
    Install,
    /// Stop and remove the system service
    Uninstall,
    /// Show service status
    Status,
    /// Tail service logs
    Log,
}

fn init_tracing(verbosity: u8) {
    let default_filter = match verbosity {
        0 => "boxyncd=info",
        1 => "boxyncd=debug",
        2 => "boxyncd=trace",
        _ => "trace",
    };

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| default_filter.into()),
        )
        .init();
}

/// Check inotify watch limits on Linux and warn if they look too low.
fn check_inotify_limits() {
    let path = "/proc/sys/fs/inotify/max_user_watches";
    if let Ok(content) = std::fs::read_to_string(path)
        && let Ok(limit) = content.trim().parse::<u64>()
    {
        if limit < 65536 {
            tracing::warn!(
                max_user_watches = limit,
                "inotify watch limit is low — you may hit issues with large trees. \
                 Increase with: echo 524288 | sudo tee {path}"
            );
        } else {
            tracing::debug!(max_user_watches = limit, "inotify watch limit OK");
        }
    }
}

/// Clean up stale pending_operations from a previous crash.
async fn cleanup_stale_operations(pool: &sqlx::SqlitePool) -> Result<()> {
    let result = sqlx::query(
        "UPDATE pending_operations SET state = 'failed', \
         updated_at = datetime('now') \
         WHERE state = 'in_progress'",
    )
    .execute(pool)
    .await?;

    let affected = result.rows_affected();
    if affected > 0 {
        tracing::warn!(
            count = affected,
            "marked stale in-progress operations as failed (from prior crash)"
        );
    }
    Ok(())
}

/// How the daemon treats one local change event.
#[derive(Debug, PartialEq, Eq)]
enum LocalChangeKind {
    /// Nothing to sync: an echo of our own work, or a control file that
    /// never syncs (the alert file, the filter report).
    Ignore,
    /// The root's filter file changed: build a new report.
    FilterFile,
    /// A real change of this path, relative to the sync root.
    Path(String),
}

/// Classify a local change event. The alert file and the filter report are
/// ignored, the root's filter file is reported as such. Anything else is
/// checked for being just an echo (for example from our own downloads).
/// That check uses the inode change time (ctime): user space cannot set it,
/// so if ctime predates the last sync the file is truly unchanged.
async fn check_local_change(
    pool: &sqlx::SqlitePool,
    cfg: &config::Config,
    change: &sync::local_watcher::LocalChange,
) -> LocalChangeKind {
    let root = &cfg.sync[change.root_index];
    let base_path = &root.local_path;

    // Ignore changes inside the trash directory
    if let Some(resolved) = root.resolved_remote_trash_path()
        && change.path.starts_with(&resolved)
    {
        return LocalChangeKind::Ignore;
    }

    let relative = match change.path.strip_prefix(base_path) {
        Ok(r) if r.as_os_str().is_empty() => return LocalChangeKind::Ignore, // sync root dir itself
        Ok(_) => match crate::util::path::relative_path(
            base_path,
            &change.path,
            cfg.general.legacy_filename_charset,
        ) {
            Ok(rel) => rel,
            Err(_) => return LocalChangeKind::Path(String::new()),
        },
        Err(_) => return LocalChangeKind::Path(String::new()), // shouldn't happen, let caller handle
    };

    if sync::reconciler::is_alert_path(&relative)
        || root.report_rel().as_deref() == Some(relative.as_str())
    {
        return LocalChangeKind::Ignore;
    }
    if root.filter_rel().as_deref() == Some(relative.as_str()) {
        return LocalChangeKind::FilterFile;
    }

    let meta = tokio::fs::symlink_metadata(&change.path).await.ok();
    let db_entry = sync::state::get_by_path(pool, change.root_index as i64, &relative)
        .await
        .ok()
        .flatten();

    let is_echo = match (meta, db_entry) {
        (Some(m), Some(entry)) => sync::unchanged_since_sync(&m, &entry),
        // Deleted and already removed from DB → echo from our own delete
        (None, None) => true,
        // New file or deletion not yet processed → real change
        _ => false,
    };

    if is_echo {
        LocalChangeKind::Ignore
    } else {
        LocalChangeKind::Path(relative)
    }
}

/// The roots with a filter file whose local folder exists. Roots with a
/// missing folder are skipped: there is no filter file to read.
fn filter_roots(cfg: &config::Config) -> Vec<usize> {
    cfg.sync
        .iter()
        .enumerate()
        .filter(|(_, r)| r.filter_file.is_some() && r.local_path.is_dir())
        .map(|(i, _)| i)
        .collect()
}

/// Mark the filter roots among `roots` as due now, so their filter file is looked at.
fn mark_filter_roots(sched: &mut sync::FilterScheduler, cfg: &config::Config, roots: &[usize]) {
    let now = std::time::Instant::now();
    let at = now.checked_sub(sync::FILTER_QUIET).unwrap_or(now);
    for root in filter_roots(cfg) {
        if roots.contains(&root) {
            sched.mark(root, at);
        }
    }
}

/// Run trash cleanup for the roots among `roots` that have a local trash bin configured.
async fn trash_cleanup(pool: &sqlx::SqlitePool, cfg: &config::Config, roots: &[usize]) {
    for (index, root) in cfg.sync.iter().enumerate() {
        if !roots.contains(&index) {
            continue;
        }
        if let Some(resolved) = root.resolved_remote_trash_path() {
            let days = root.remote_trash_retention_days();
            if let Err(e) = sync::trash::cleanup_trash(pool, index as i64, &resolved, days).await {
                tracing::error!(
                    root = %root.local_path.display(),
                    error = %e,
                    "trash cleanup failed"
                );
            }
        }
    }
}

/// Targeted work waiting in the event loop.
#[derive(Default)]
struct Pending {
    /// Per-file local changes, as (root, relative path).
    local: std::collections::HashSet<(usize, String)>,
    /// Keyed by (root_index, box_id) to deduplicate: Box fires many events
    /// per action (thumbnail generation, indexing, etc.).
    remote: std::collections::HashMap<(usize, String), sync::RemoteEvent>,
    /// Roots whose watcher lost events; they get a full sync.
    rescan: std::collections::BTreeSet<usize>,
}

impl Pending {
    fn is_empty(&self) -> bool {
        self.local.is_empty() && self.remote.is_empty() && self.rescan.is_empty()
    }

    /// A full sync of `roots` covers their pending targeted changes.
    fn covered_by_full_sync(&mut self, roots: &[usize]) {
        self.local.retain(|(r, _)| !roots.contains(r));
        self.remote.retain(|(r, _), _| !roots.contains(r));
        self.rescan.retain(|r| !roots.contains(r));
    }
}

/// A full sync of `roots` with the work that goes with it: trash cleanup,
/// a look at their filter files, and dropping the targeted work it covers.
/// The periodic sync and the sync after lost watcher events both use it.
async fn full_sync(
    engine: &sync::SyncEngine,
    pool: &sqlx::SqlitePool,
    cfg: &config::Config,
    roots: &[usize],
    filter_sched: &mut sync::FilterScheduler,
    suppressed_remote: &mut std::collections::HashSet<usize>,
    pending: &mut Pending,
) {
    for root in roots {
        suppressed_remote.remove(root);
    }
    match engine.run_full_sync_of(roots).await {
        Ok(outcome) => {
            if outcome.modified_remote {
                suppressed_remote.extend(roots.iter().copied());
            }
        }
        Err(e) => {
            tracing::error!(error = %e, "full sync failed");
        }
    }
    trash_cleanup(pool, cfg, roots).await;
    pending.covered_by_full_sync(roots);
    mark_filter_roots(filter_sched, cfg, roots);
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    init_tracing(cli.verbose);

    // Install the Graviola crypto provider as the process-wide default for
    // rustls (reqwest is built with `rustls-no-provider`). Graviola is pure
    // Rust with formally-verified assembly — no C toolchain required.
    rustls_graviola::default_provider()
        .install_default()
        .expect("failed to install rustls crypto provider");

    // Service commands don't need config
    if let Command::Service { action } = cli.command {
        return match action {
            ServiceAction::Install => service::install(cli.config.as_deref()),
            ServiceAction::Uninstall => service::uninstall(),
            ServiceAction::Status => service::status(),
            ServiceAction::Log => service::log(),
        };
    }

    // Auth only needs auth config, not sync roots — works without a config file
    // when built-in credentials are available (official release builds).
    if let Command::Auth = cli.command {
        let cfg = match config::load_config(cli.config.as_deref()) {
            Ok(c) => c,
            Err(_) if config::has_builtin_credentials() => config::auth_only_config(),
            Err(e) => return Err(e),
        };
        return auth::run_auth_flow(&cfg).await;
    }

    let cfg = config::load_config(cli.config.as_deref())?;

    let db_path = cfg.general.db_path.as_deref();

    match cli.command {
        Command::Auth => unreachable!("handled above"),
        Command::Start => {
            check_inotify_limits();
            config::log_rule_hints(&cfg);

            let pool = db::init_db(db_path).await?;
            cleanup_stale_operations(&pool).await?;

            let token_mgr = Arc::new(auth::TokenManager::new(&cfg)?);
            let client = Arc::new(box_api::BoxClient::new(token_mgr));
            let engine = Arc::new(sync::SyncEngine::new(
                pool.clone(),
                client.clone(),
                cfg.clone(),
            ));

            if let Err(e) = engine.prepare_filters().await {
                tracing::error!(error = %e, "cannot prepare the filter files");
            }
            tracing::info!("boxyncd daemon ready — running initial sync");
            let all_roots: Vec<usize> = (0..cfg.sync.len()).collect();
            if let Err(e) = engine.run_full_sync().await {
                tracing::error!(error = %e, "initial sync failed");
            }
            trash_cleanup(&pool, &cfg, &all_roots).await;

            // Filter files are processed in the background, one at a time
            // per root, once they have been quiet for a while.
            let mut filter_sched = sync::FilterScheduler::new();
            mark_filter_roots(&mut filter_sched, &cfg, &all_roots);
            let (filter_tx, mut filter_rx) = tokio::sync::mpsc::unbounded_channel();
            let mut filter_timer = tokio::time::interval(std::time::Duration::from_secs(1));
            filter_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

            // Start local file watchers
            let roots: Vec<(usize, PathBuf)> = cfg
                .sync
                .iter()
                .enumerate()
                .map(|(i, r)| (i, r.local_path.clone()))
                .collect();
            let (mut local_rx, mut watcher) =
                sync::local_watcher::start_local_watchers(&roots, cfg.general.local_debounce_ms)?;

            // Start remote event watcher (single global watcher for all roots)
            let cancel = tokio_util::sync::CancellationToken::new();
            let box_folder_ids: Vec<String> =
                cfg.sync.iter().map(|r| r.box_folder_id.clone()).collect();
            let mut remote_rx = sync::remote_watcher::start_remote_watcher(
                client,
                pool.clone(),
                box_folder_ids,
                cancel.clone(),
            );

            // SIGTERM handling (for systemd graceful stop)
            let mut sigterm =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;

            // Main event loop
            let interval = cfg.general.full_sync_interval_secs;
            tracing::info!(interval_secs = interval, "entering sync loop");

            // Per-file pending sets for targeted incremental sync
            let mut pending = Pending::default();

            let mut sync_timer = tokio::time::interval(std::time::Duration::from_secs(interval));
            sync_timer.tick().await; // consume the initial instant tick

            // Remote echo suppression: after uploading/deleting on Box, suppress
            // the next remote watcher event for that root.
            let mut suppressed_remote: std::collections::HashSet<usize> =
                std::collections::HashSet::new();

            loop {
                let has_pending = !pending.is_empty();
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {
                        tracing::info!("received SIGINT, shutting down");
                        cancel.cancel();
                        break;
                    }

                    _ = sigterm.recv() => {
                        tracing::info!("received SIGTERM, shutting down");
                        cancel.cancel();
                        break;
                    }

                    // Local change detected — check if the file actually changed
                    Some(change) = local_rx.recv() => {
                        if change.rescan {
                            pending.rescan.insert(change.root_index);
                            continue;
                        }
                        match check_local_change(&pool, &cfg, &change).await {
                            LocalChangeKind::Path(relative_path) => {
                                tracing::debug!(
                                    root_index = change.root_index,
                                    path = %relative_path,
                                    "local change detected"
                                );
                                pending.local.insert((change.root_index, relative_path));
                                // The folder may hold its first content now.
                                if cfg.sync[change.root_index].is_upload_only()
                                    && engine.filter_file_is_held(change.root_index as i64)
                                {
                                    mark_filter_roots(
                                        &mut filter_sched,
                                        &cfg,
                                        &[change.root_index],
                                    );
                                }
                            }
                            LocalChangeKind::FilterFile => {
                                tracing::debug!(
                                    root_index = change.root_index,
                                    "filter file changed"
                                );
                                filter_sched.mark(change.root_index, std::time::Instant::now());
                            }
                            LocalChangeKind::Ignore => {
                                tracing::debug!(
                                    path = %change.path.display(),
                                    "ignoring unchanged path"
                                );
                            }
                        }
                    }

                    // Process the filter files that have been quiet long enough
                    _ = filter_timer.tick() => {
                        for root in filter_sched.due(std::time::Instant::now()) {
                            if !cfg.sync[root].local_path.is_dir() {
                                filter_sched.finished(root);
                                continue;
                            }
                            let engine = engine.clone();
                            let tx = filter_tx.clone();
                            tokio::spawn(async move {
                                let result = engine.process_filter_file(root as i64).await;
                                let _ = tx.send((root, result));
                            });
                        }
                    }

                    // A filter file was processed; sync the root once its rules were confirmed
                    Some((root, result)) = filter_rx.recv() => {
                        filter_sched.finished(root);
                        match result {
                            Ok(outcome) if outcome.activated => {
                                tracing::info!(root_index = root, "filter confirmed, syncing root");
                                let result = engine.sync_one_root(root as i64).await;
                                pending.covered_by_full_sync(&[root]);
                                match result {
                                    Ok(outcome) => {
                                        if outcome.modified_remote {
                                            suppressed_remote.insert(root);
                                        }
                                    }
                                    Err(e) => {
                                        tracing::error!(
                                            root_index = root,
                                            error = %e,
                                            "sync after filter confirmation failed"
                                        );
                                    }
                                }
                            }
                            Ok(_) => {}
                            Err(e) => {
                                tracing::error!(
                                    root_index = root,
                                    error = %e,
                                    "cannot process the filter file"
                                );
                            }
                        }
                    }

                    // Remote change detected
                    Some(change) = remote_rx.recv() => {
                        if suppressed_remote.remove(&change.root_index) {
                            tracing::debug!(
                                root_index = change.root_index,
                                "suppressing remote echo from own sync"
                            );
                        } else {
                            tracing::debug!(
                                root_index = change.root_index,
                                event_count = change.events.len(),
                                "remote change signal received"
                            );
                            for event in change.events {
                                if let Some(ref box_id) = event.box_id {
                                    // Dedup: keep latest event per (root, box_id)
                                    pending.remote.insert(
                                        (change.root_index, box_id.clone()),
                                        event,
                                    );
                                }
                            }
                        }
                    }

                    // Periodic full sync timer
                    _ = sync_timer.tick() => {
                        tracing::debug!("periodic full sync");
                        full_sync(
                            &engine,
                            &pool,
                            &cfg,
                            &all_roots,
                            &mut filter_sched,
                            &mut suppressed_remote,
                            &mut pending,
                        )
                        .await;
                        watcher.rewatch();
                    }

                    // Short delay to batch incremental changes, then process per-file
                    _ = tokio::time::sleep(std::time::Duration::from_millis(500)),
                        if has_pending => {
                        let rescan: Vec<usize> = pending.rescan.iter().copied().collect();
                        if !rescan.is_empty() {
                            tracing::info!(
                                roots = ?rescan,
                                "full sync after lost watcher events or a removed root folder"
                            );
                            full_sync(
                                &engine,
                                &pool,
                                &cfg,
                                &rescan,
                                &mut filter_sched,
                                &mut suppressed_remote,
                                &mut pending,
                            )
                            .await;
                            watcher.rewatch();
                        }
                        let mut local_items: Vec<(usize, String)> = pending.local.drain().collect();
                        // Sort by path depth so parent directories are processed
                        // before their children (avoids "parent not found" errors).
                        local_items.sort_by(|a, b| {
                            let a_depth = a.1.matches('/').count();
                            let b_depth = b.1.matches('/').count();
                            a_depth.cmp(&b_depth).then(a.1.cmp(&b.1))
                        });
                        let remote_map = std::mem::take(&mut pending.remote);

                        for (root_index, relative_path) in local_items {
                            tracing::info!(
                                root_index,
                                path = %relative_path,
                                "targeted local sync"
                            );
                            match engine
                                .sync_local_change(root_index as i64, &relative_path)
                                .await
                            {
                                Ok(outcome) => {
                                    if outcome.modified_remote {
                                        suppressed_remote.insert(root_index);
                                    }
                                }
                                Err(e) => {
                                    tracing::error!(
                                        path = %relative_path,
                                        error = %e,
                                        "targeted local sync failed"
                                    );
                                }
                            }
                        }

                        for ((root_index, _box_id), event) in &remote_map {
                            match engine
                                .sync_remote_change(*root_index as i64, event)
                                .await
                            {
                                Ok(outcome) => {
                                    if outcome.modified_remote {
                                        suppressed_remote.insert(*root_index);
                                    }
                                }
                                Err(e) => {
                                    tracing::error!(
                                        root_index,
                                        event_type = %event.event_type,
                                        error = %e,
                                        "targeted remote sync failed"
                                    );
                                }
                            }
                        }
                    }
                }
            }

            tracing::info!("closing database");
            pool.close().await;
            tracing::info!("boxyncd stopped");
        }
        Command::Status => {
            let pool = db::init_db(db_path).await?;
            print_status(&pool, &cfg).await?;
            pool.close().await;
        }
        Command::SyncNow => {
            let pool = db::init_db(db_path).await?;
            cleanup_stale_operations(&pool).await?;

            let token_mgr = Arc::new(auth::TokenManager::new(&cfg)?);
            let client = Arc::new(box_api::BoxClient::new(token_mgr));
            let engine = sync::SyncEngine::new(pool.clone(), client, cfg.clone());

            engine.prepare_filters().await?;
            for root in filter_roots(&cfg) {
                if let Err(e) = engine.process_filter_file(root as i64).await {
                    tracing::error!(
                        root = %cfg.sync[root].local_path.display(),
                        error = %e,
                        "cannot process the filter file"
                    );
                }
            }

            tracing::info!("running full sync");
            engine.run_full_sync().await?;

            pool.close().await;
            println!("sync complete");
        }
        Command::DryRun => {
            let exit_code = run_dry_run(&cfg).await;
            std::process::exit(exit_code);
        }
        Command::Resume {
            target,
            from_box,
            accept_missing,
        } => {
            // clap refuses both options together.
            let mode = if accept_missing {
                ResumeMode::AcceptMissing
            } else if from_box {
                ResumeMode::FromBox
            } else {
                ResumeMode::Restored
            };
            let pool = db::init_db(db_path).await?;
            let token_mgr = Arc::new(auth::TokenManager::new(&cfg)?);
            let client = Arc::new(box_api::BoxClient::new(token_mgr));
            let engine = sync::SyncEngine::new(pool.clone(), client, cfg.clone());
            let exit = run_resume(&engine, &pool, &cfg, target.as_deref(), mode).await;
            pool.close().await;
            std::process::exit(exit);
        }
        Command::Service { .. } => unreachable!("handled above"),
    }

    Ok(())
}

/// Print a detailed sync status summary.
async fn print_status(pool: &sqlx::SqlitePool, cfg: &config::Config) -> Result<()> {
    let suspended = sync::state::list_suspended(pool).await?;
    if !suspended.is_empty() {
        println!("⚠  SUSPENDED SYNC ROOTS (deletions to Box are blocked):");
        for s in &suspended {
            let path = cfg
                .sync
                .get(s.sync_root_index as usize)
                .map(|r| r.local_path.display().to_string())
                .unwrap_or_else(|| format!("root #{}", s.sync_root_index));
            println!(
                "   {path}\n      reason: {}\n      since:  {}\n      fix:    {}",
                s.reason.as_deref().unwrap_or("(unknown)"),
                s.suspended_at.as_deref().unwrap_or("(unknown)"),
                resume_commands(cfg, s.sync_root_index as usize),
            );
        }
        println!();
    }

    // Overall counts
    let total: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM sync_entries")
        .fetch_one(pool)
        .await?;
    let files: (i64,) =
        sqlx::query_as("SELECT COUNT(*) FROM sync_entries WHERE entry_type = 'file'")
            .fetch_one(pool)
            .await?;
    let folders: (i64,) =
        sqlx::query_as("SELECT COUNT(*) FROM sync_entries WHERE entry_type = 'folder'")
            .fetch_one(pool)
            .await?;
    let errors: (i64,) =
        sqlx::query_as("SELECT COUNT(*) FROM sync_entries WHERE sync_status = 'error'")
            .fetch_one(pool)
            .await?;
    let conflicts: (i64,) =
        sqlx::query_as("SELECT COUNT(*) FROM sync_entries WHERE sync_status = 'conflict'")
            .fetch_one(pool)
            .await?;

    println!("boxyncd status");
    println!("=============");
    println!(
        "Tracked: {} total ({} files, {} folders)",
        total.0, files.0, folders.0
    );

    if errors.0 > 0 {
        println!("Errors:  {}", errors.0);
    }
    if conflicts.0 > 0 {
        println!("Conflicts: {}", conflicts.0);
    }

    // Per-root breakdown
    for (i, root) in cfg.sync.iter().enumerate() {
        let root_index = i as i64;
        let count: (i64,) =
            sqlx::query_as("SELECT COUNT(*) FROM sync_entries WHERE sync_root_index = ?")
                .bind(root_index)
                .fetch_one(pool)
                .await?;

        let root_errors: (i64,) = sqlx::query_as(
            "SELECT COUNT(*) FROM sync_entries WHERE sync_root_index = ? AND sync_status = 'error'",
        )
        .bind(root_index)
        .fetch_one(pool)
        .await?;

        let last_sync = sqlx::query(
            "SELECT MAX(last_sync_at) as last FROM sync_entries WHERE sync_root_index = ?",
        )
        .bind(root_index)
        .fetch_one(pool)
        .await?;
        let last_sync_at: Option<String> = last_sync.get("last");

        println!();
        println!(
            "Root #{}: {} -> box:{}",
            i,
            root.local_path.display(),
            root.box_folder_id
        );
        println!("  Entries: {}", count.0);
        if root_errors.0 > 0 {
            println!("  Errors:  {}", root_errors.0);
        }
        if let Some(ts) = last_sync_at {
            println!("  Last sync: {ts}");
        } else {
            println!("  Last sync: never");
        }
        if let Some(filter_rel) = root.filter_rel() {
            println!(
                "  {}",
                filter_status_line(pool, root, i, &filter_rel).await?
            );
        }
    }

    // Show global stream position
    if let Ok(Some(pos)) = sync::state::get_stream_position(pool, -1).await {
        println!();
        println!("Stream position: {pos}");
    }

    // Show errored entries
    if errors.0 > 0 {
        println!();
        println!("Recent errors:");
        let err_rows = sqlx::query(
            "SELECT relative_path, last_error, retry_count FROM sync_entries \
             WHERE sync_status = 'error' ORDER BY last_sync_at DESC LIMIT 10",
        )
        .fetch_all(pool)
        .await?;

        for row in &err_rows {
            let path: &str = row.get("relative_path");
            let error: Option<&str> = row.get("last_error");
            let retries: i64 = row.get("retry_count");
            println!(
                "  {} (retries: {}): {}",
                path,
                retries,
                error.unwrap_or("unknown")
            );
        }
    }

    Ok(())
}

/// The status line of a root with a filter file. It is active only while the
/// confirmation counts, as for the sync itself.
async fn filter_status_line(
    pool: &sqlx::SqlitePool,
    root: &config::SyncRoot,
    root_index: usize,
    filter_rel: &str,
) -> Result<String> {
    let confirmed = sync::state::get_filter_state(pool, root_index as i64)
        .await?
        .filter(|st| sync::confirmed_rules(root, st).is_some())
        .and_then(|st| match (st.confirmed_key, st.confirmed_at) {
            (Some(key), Some(at)) => Some((key, at)),
            _ => None,
        });
    Ok(match confirmed {
        Some((key, at)) => format!("filter: ACTIVE (key {key}, confirmed {at})"),
        None => format!(
            "filter: WAITING for confirmation in {}",
            root.local_path.join(filter_rel).display()
        ),
    })
}

/// Run dry-run checks and print checklist-style output.
/// Returns process exit code: 0 on success, 1 on any error.
async fn run_dry_run(cfg: &config::Config) -> i32 {
    let mut errors = 0u32;

    println!("boxyncd dry-run");
    println!("===============");
    println!("Config:          ok");

    // --- Auth token ---
    let token_mgr = match auth::TokenManager::new(cfg) {
        Ok(tm) => {
            println!("Auth token:      ok (token loaded)");
            Some(Arc::new(tm))
        }
        Err(e) => {
            println!("Auth token:      FAIL ({e:#})");
            errors += 1;
            None
        }
    };

    // --- Box API connectivity ---
    let client = token_mgr.map(|tm| Arc::new(box_api::BoxClient::new(tm)));
    let user_name = if let Some(ref c) = client {
        match c.get_current_user().await {
            Ok(name) => {
                println!("Box connection:  ok (logged in as \"{name}\")");
                Some(name)
            }
            Err(e) => {
                println!("Box connection:  FAIL ({e:#})");
                errors += 1;
                None
            }
        }
    } else {
        println!("Box connection:  skipped (no auth token)");
        None
    };
    let _ = user_name; // used only for display above

    // --- Open DB read-only (if it exists) ---
    let ro_pool = match db::open_db_readonly(cfg.general.db_path.as_deref()).await {
        Ok(p) => p,
        Err(e) => {
            tracing::warn!(error = %e, "could not open DB read-only, proceeding without baseline");
            None
        }
    };

    // Suspended roots come from the real on-disk DB; without one there are none.
    let suspended = if let Some(ref p) = ro_pool {
        sync::state::list_suspended(p).await.unwrap_or_default()
    } else {
        Vec::new()
    };
    let is_suspended = |idx: usize| suspended.iter().any(|s| s.sync_root_index as usize == idx);

    // For SyncEngine we need a pool. If no DB exists, create an in-memory one.
    let pool_for_engine = if let Some(ref p) = ro_pool {
        p.clone()
    } else {
        db::memory_db()
            .await
            .expect("failed to create in-memory SQLite pool")
    };

    // --- Per-root checks ---
    for (i, root) in cfg.sync.iter().enumerate() {
        println!();
        println!(
            "Root #{}: {} -> box:{}",
            i,
            root.local_path.display(),
            root.box_folder_id
        );

        // Local path check
        let local_ok = if root.is_upload_only() && root.local_path.is_dir() {
            // boxyncd writes no synced file here, so probe reading only.
            match std::fs::read_dir(&root.local_path) {
                Ok(_) => {
                    println!("  Local path:    ok (exists, readable)");
                    true
                }
                Err(_) => {
                    println!("  Local path:    FAIL (directory exists but is not readable)");
                    errors += 1;
                    false
                }
            }
        } else if root.local_path.is_dir() {
            // Probe writability by creating and removing a temp file
            let probe = root.local_path.join(".boxyncd-dry-run-probe");
            match std::fs::File::create(&probe) {
                Ok(_) => {
                    let _ = std::fs::remove_file(&probe);
                    println!("  Local path:    ok (exists, writable)");
                    true
                }
                Err(_) => {
                    println!("  Local path:    FAIL (directory exists but is not writable)");
                    errors += 1;
                    false
                }
            }
        } else if root.local_path.exists() {
            println!("  Local path:    FAIL (exists but is not a directory)");
            errors += 1;
            false
        } else {
            println!("  Local path:    FAIL (directory does not exist)");
            errors += 1;
            false
        };

        // Box folder check
        let folder_ok = if let Some(ref c) = client {
            match c.get_folder_info(&root.box_folder_id).await {
                Ok(folder) => {
                    println!("  Box folder:    ok (name: \"{}\")", folder.name);
                    true
                }
                Err(e) => {
                    println!("  Box folder:    FAIL ({e:#})");
                    errors += 1;
                    false
                }
            }
        } else {
            println!("  Box folder:    skipped (no Box connection)");
            false
        };

        // Sync preview
        if is_suspended(i) {
            println!(
                "  Status:        SUSPENDED (vanished local folder) — run `{} resume`",
                cfg.cli_prefix()
            );
        } else if local_ok && folder_ok {
            let engine = sync::SyncEngine::new(
                pool_for_engine.clone(),
                client.clone().unwrap(),
                cfg.clone(),
            );
            let results = engine.dry_run().await;

            // Find our root's result
            if let Some((_, ref result)) = results.into_iter().find(|(idx, _)| *idx == i) {
                match result {
                    Ok(sync::DryRunPlan::WaitsForFilter) => {
                        println!("  Sync preview:  {}", waiting_preview(root));
                    }
                    Ok(sync::DryRunPlan::Actions {
                        actions,
                        linked,
                        replaced,
                    }) => {
                        println!(
                            "  Sync preview:  {}",
                            actions_preview(actions, linked, replaced)
                        );
                    }
                    Err(e) => {
                        println!("  Sync preview:  FAIL ({e:#})");
                        errors += 1;
                    }
                }
            }
        } else {
            println!("  Sync preview:  skipped (prerequisites not met)");
        }
    }

    // Close pools
    if let Some(p) = ro_pool {
        p.close().await;
    }

    // Summary
    println!();
    if errors == 0 {
        println!("Result: ok");
        0
    } else {
        println!(
            "Result: FAIL ({} error{})",
            errors,
            if errors == 1 { "" } else { "s" }
        );
        1
    }
}

/// The dry-run preview of a root whose filter file is not confirmed yet.
fn waiting_preview(root: &config::SyncRoot) -> String {
    let report = root.local_path.join(root.report_rel().unwrap_or_default());
    let hint = if report.exists() {
        ""
    } else {
        " (not written yet; `start` and `sync-now` write it)"
    };
    format!(
        "waiting for confirmation of the filter file, nothing syncs\n    report: {}{hint}",
        report.display()
    )
}

/// Resolve a target (path or index) to root indices; None => all suspended.
async fn resolve_resume_targets(
    pool: &sqlx::SqlitePool,
    cfg: &config::Config,
    target: Option<&str>,
) -> Result<Vec<i64>> {
    match target {
        None => Ok(sync::state::list_suspended(pool)
            .await?
            .into_iter()
            .map(|s| s.sync_root_index)
            .collect()),
        Some(t) => {
            if let Ok(idx) = t.parse::<i64>()
                && (idx as usize) < cfg.sync.len()
            {
                return Ok(vec![idx]);
            }
            // Match by local path.
            for (i, r) in cfg.sync.iter().enumerate() {
                if r.local_path.to_string_lossy() == t {
                    return Ok(vec![i as i64]);
                }
            }
            anyhow::bail!("no sync root matches '{t}'");
        }
    }
}

/// What `resume` does about tracked files that are missing locally.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ResumeMode {
    /// Refuse while one is missing.
    Restored,
    /// Download them again.
    FromBox,
    /// Take them for deleted; upload-only roots only.
    AcceptMissing,
}

/// Run the `resume` command against the resolved target(s). Returns the process exit code.
async fn run_resume(
    engine: &sync::SyncEngine,
    pool: &sqlx::SqlitePool,
    cfg: &config::Config,
    target: Option<&str>,
    mode: ResumeMode,
) -> i32 {
    let targets = match resolve_resume_targets(pool, cfg, target).await {
        Ok(t) => t,
        Err(e) => {
            eprintln!("error: {e}");
            return 1;
        }
    };
    if targets.is_empty() {
        println!("No suspended sync roots.");
        return 0;
    }
    let mut had_refusal = false;
    for idx in targets {
        let path = cfg.sync[idx as usize].local_path.display().to_string();
        let result = match mode {
            ResumeMode::Restored => engine.resume_root(idx).await.map(Into::into),
            ResumeMode::FromBox => engine.resume_root_from_box(idx).await,
            ResumeMode::AcceptMissing => accept_missing(engine, cfg, idx).await,
        };
        match result {
            Ok(sync::ResumeReport::Resumed) => {
                println!("resumed: {path}");
                if let Some(notice) = trash_notice(&cfg.sync[idx as usize]) {
                    println!("  {notice}");
                }
                if let Err(e) = engine.sync_one_root(idx).await {
                    eprintln!("  warning: sync after resume failed: {e}");
                }
            }
            Ok(sync::ResumeReport::RefusedMissing(missing)) => {
                had_refusal = true;
                eprintln!("{}", missing_refusal(cfg, idx as usize, &missing));
            }
            Ok(sync::ResumeReport::RefusedModified(files)) => {
                had_refusal = true;
                eprintln!(
                    "refused: {path} — {} locally-modified file(s) present; \
                     resolve them first: {:?}",
                    files.len(),
                    files
                );
            }
            Ok(sync::ResumeReport::RefusedUploadOnly) => {
                had_refusal = true;
                eprintln!("root {path} is upload-only; use resume without --from-box");
            }
            Err(e) => {
                had_refusal = true;
                eprintln!("error resuming {path}: {e:#}");
            }
        }
    }
    if had_refusal { 1 } else { 0 }
}

/// Release a suspended upload-only root and take its missing files for
/// deleted, after printing them. The full pass that follows deletes them on Box.
async fn accept_missing(
    engine: &sync::SyncEngine,
    cfg: &config::Config,
    root_index: i64,
) -> Result<sync::ResumeReport> {
    use sync::MissingCheck;
    let missing = match engine.check_missing(root_index).await? {
        MissingCheck::Acceptable(missing) => missing,
        MissingCheck::TwoWay => anyhow::bail!(
            "--accept-missing works only for an upload-only root; use `{}`",
            from_box_command(cfg, Some(&cfg.sync[root_index as usize]))
        ),
        MissingCheck::NotSuspended => anyhow::bail!("the root is not suspended"),
        MissingCheck::FilterWaiting => {
            anyhow::bail!("the filter file waits for confirmation; confirm it first")
        }
        MissingCheck::NoContent(reason) => {
            anyhow::bail!("{reason} (file system not mounted?), nothing was accepted as deleted")
        }
        MissingCheck::Unreadable(path, error) => {
            anyhow::bail!("cannot tell whether {path} is missing: {error}")
        }
    };
    println!("{}", accepted_text(cfg, root_index as usize, &missing));
    engine.release_root(root_index).await?;
    Ok(sync::ResumeReport::Resumed)
}

/// What `resume --accept-missing` prints before it releases the root.
fn accepted_text(cfg: &config::Config, root_index: usize, missing: &[String]) -> String {
    let path = cfg.sync[root_index].local_path.display();
    if missing.is_empty() {
        return format!("{path}: no tracked path is missing");
    }
    let mut text = format!(
        "{path}: {} tracked path(s) missing locally count as deleted. \
         The sync that follows deletes those inside the rules on Box:",
        missing.len()
    );
    push_first_paths(&mut text, "delete", missing);
    text
}

/// What the sync after a resume moves to the Box trash besides the tracked
/// paths, for an upload-only root.
fn trash_notice(root: &config::SyncRoot) -> Option<String> {
    if !root.is_upload_only() {
        return None;
    }
    let left_out = if root.filter_file.is_some() {
        ", and those that the rules leave out"
    } else {
        ""
    };
    Some(format!(
        "in the sync that follows, Box items inside the rules that do not exist locally \
         go to the Box trash{left_out}"
    ))
}

/// Append the first ten `paths`, one per line after `label`, and say when
/// there are more.
fn push_first_paths(text: &mut String, label: &str, paths: &[String]) {
    const SHOWN: usize = 10;
    for path in paths.iter().take(SHOWN) {
        text.push_str(&format!("\n  {label}: {path}"));
    }
    if paths.len() > SHOWN {
        text.push_str(&format!("\n  ... {SHOWN} of {} shown", paths.len()));
    }
}

/// The command that accepts the missing files of this root as deleted.
fn accept_missing_command(cfg: &config::Config, root: &config::SyncRoot) -> String {
    format!(
        "{} resume --accept-missing {}",
        cfg.cli_prefix(),
        shell_quote(&root.local_path.to_string_lossy())
    )
}

/// The command that downloads the missing files of this root again. Without
/// a path it does so for every suspended root, so that form is only for a
/// root that is no longer in the config.
fn from_box_command(cfg: &config::Config, root: Option<&config::SyncRoot>) -> String {
    let mut command = format!("{} resume --from-box", cfg.cli_prefix());
    if let Some(root) = root {
        command.push(' ');
        command.push_str(&shell_quote(&root.local_path.to_string_lossy()));
    }
    command
}

/// Why `resume` refuses a root whose tracked paths are `missing` locally, with
/// the first of them: an admin can look for links, or judge whether the files
/// of an upload-only root may be deleted on Box.
fn missing_refusal(cfg: &config::Config, root_index: usize, missing: &[String]) -> String {
    let root = &cfg.sync[root_index];
    let advice = if root.is_upload_only() {
        format!(
            "Check that every file system below the root is mounted and restore the folder \
             fully, or use `{}` to delete the missing files on Box.",
            accept_missing_command(cfg, root)
        )
    } else {
        format!(
            "Restore the folder fully, or use `{}`. \
             A symbolic link in the place of a file or folder, and a folder in the place \
             of a file, count as missing: remove them before `--from-box`.",
            from_box_command(cfg, Some(root))
        )
    };
    let mut text = format!(
        "refused: {} — {} tracked file(s) still missing locally. {advice}",
        root.local_path.display(),
        missing.len()
    );
    push_first_paths(&mut text, "missing", missing);
    text
}

/// The commands that release a suspended root.
fn resume_commands(cfg: &config::Config, root_index: usize) -> String {
    let cli = cfg.cli_prefix();
    let other = match cfg.sync.get(root_index) {
        Some(root) if root.is_upload_only() => accept_missing_command(cfg, root),
        root => from_box_command(cfg, root),
    };
    format!("{cli} resume   (or: {other})")
}

/// The preview of a root that syncs. A root with `linked` folders or `replaced`
/// items is never up to date: what Box has for them does not sync.
fn actions_preview(
    actions: &[sync::reconciler::SyncAction],
    linked: &[String],
    replaced: &[String],
) -> String {
    if actions.is_empty() && linked.is_empty() && replaced.is_empty() {
        return "up to date".into();
    }
    let mut text = format!("{} action(s)", actions.len());
    for action in actions {
        let (verb, path) = describe_action(action);
        text.push_str(&format!("\n    {verb:<12} {path}"));
    }
    for link in linked {
        text.push_str(&format!(
            "\n    {:<12} {link} (symbolic link, nothing is downloaded behind it)",
            "skipped"
        ));
    }
    for path in replaced {
        text.push_str(&format!(
            "\n    {:<12} {path} (symbolic link or special file in the place of a synced item, \
             nothing changes here or on Box)",
            "skipped"
        ));
    }
    text
}

/// Return a human-readable (verb, path) pair for a sync action.
fn describe_action(action: &sync::reconciler::SyncAction) -> (&'static str, &str) {
    use sync::reconciler::SyncAction;
    match action {
        SyncAction::Upload { relative_path, .. } => ("upload", relative_path),
        SyncAction::UploadVersion { relative_path, .. } => ("upload", relative_path),
        SyncAction::Download { relative_path, .. } => ("download", relative_path),
        SyncAction::DeleteLocal { relative_path } => ("del-local", relative_path),
        SyncAction::DeleteRemote { relative_path, .. } => ("del-remote", relative_path),
        SyncAction::TrashRemote { relative_path, .. } => ("del-remote", relative_path),
        SyncAction::CreateLocalDir { relative_path } => ("mkdir", relative_path),
        SyncAction::CreateRemoteDir { relative_path, .. } => ("mkdir-remote", relative_path),
        SyncAction::Conflict { relative_path, .. } => ("conflict", relative_path),
        SyncAction::RemoveDbEntry { .. } => ("cleanup", "(db entry)"),
        SyncAction::RecordSynced { relative_path } => ("record", relative_path),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn filter_file_event_is_classified() {
        let dir = tempfile::tempdir().unwrap();
        let mut root: config::SyncRoot = toml::from_str(
            "local_path='/s'\nbox_folder_id='1'\nfilter_file='sub/boxyncd-filter.txt'",
        )
        .unwrap();
        root.local_path = dir.path().to_path_buf();
        let mut cfg = config::auth_only_config();
        cfg.sync.push(root);
        let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!("./migrations").run(&pool).await.unwrap();
        // A file named like the filter file but outside its folder syncs.
        std::fs::write(dir.path().join("notes.txt"), b"x").unwrap();
        std::fs::write(dir.path().join("boxyncd-filter.txt"), b"x").unwrap();

        let kind = async |rel: &str| {
            let change = sync::local_watcher::LocalChange {
                root_index: 0,
                path: dir.path().join(rel),
                rescan: false,
            };
            check_local_change(&pool, &cfg, &change).await
        };
        assert_eq!(
            kind("sub/boxyncd-filter.txt").await,
            LocalChangeKind::FilterFile
        );
        assert_eq!(
            kind("sub/boxyncd-filter-report.txt").await,
            LocalChangeKind::Ignore
        );
        assert_eq!(kind("00-BOXYNCD-ALERT.txt").await, LocalChangeKind::Ignore);
        assert_eq!(
            kind("deep/er/00-BOXYNCD-ALERT.txt").await,
            LocalChangeKind::Ignore
        );
        assert_eq!(
            kind("notes.txt").await,
            LocalChangeKind::Path("notes.txt".into())
        );
        assert_eq!(
            kind("boxyncd-filter.txt").await,
            LocalChangeKind::Path("boxyncd-filter.txt".into())
        );
    }

    /// A two-way root /b and an upload-only root /u.
    fn both_directions() -> config::Config {
        let mut cfg = config::auth_only_config();
        for root in [
            "local_path='/b'\nbox_folder_id='1'",
            "local_path='/u'\nbox_folder_id='2'\ndirection='upload'",
        ] {
            cfg.sync.push(toml::from_str(root).unwrap());
        }
        cfg
    }

    #[test]
    fn resume_refusal_names_missing_paths() {
        let cfg = both_directions();
        let missing: Vec<String> = (10..22).map(|i| format!("d/{i}.txt")).collect();

        let two_way = missing_refusal(&cfg, 0, &missing);
        let two_way: Vec<&str> = two_way.lines().collect();
        assert_eq!(
            two_way[0],
            "refused: /b — 12 tracked file(s) still missing locally. \
             Restore the folder fully, or use `boxyncd resume --from-box /b`. \
             A symbolic link in the place of a file or folder, and a folder in the place \
             of a file, count as missing: remove them before `--from-box`."
        );
        let text = missing_refusal(&cfg, 1, &missing);
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(two_way[1..], lines[1..]);
        assert_eq!(
            lines[0],
            "refused: /u — 12 tracked file(s) still missing locally. \
             Check that every file system below the root is mounted and restore the folder \
             fully, or use `boxyncd resume --accept-missing /u` to delete the missing files on Box."
        );
        assert_eq!(lines[1], "  missing: d/10.txt");
        assert_eq!(lines[10], "  missing: d/19.txt");
        assert_eq!(lines[11..], ["  ... 10 of 12 shown"]);

        // Nothing is cut off up to ten paths.
        let text = missing_refusal(&cfg, 1, &missing[..10]);
        assert_eq!(text.lines().count(), 11, "{text}");
    }

    #[test]
    fn preview_names_linked_folders() {
        use sync::reconciler::SyncAction;
        let linked = ["d".to_string()];
        let skipped = "    skipped      d (symbolic link, nothing is downloaded behind it)";
        assert_eq!(actions_preview(&[], &[], &[]), "up to date");
        assert_eq!(
            actions_preview(&[], &linked, &[]),
            format!("0 action(s)\n{skipped}")
        );
        let mkdir = [SyncAction::CreateLocalDir {
            relative_path: "n".into(),
        }];
        assert_eq!(
            actions_preview(&mkdir, &linked, &[]),
            format!("1 action(s)\n    mkdir        n\n{skipped}")
        );
        assert_eq!(
            actions_preview(&[], &[], &["f".to_string()]),
            "0 action(s)\n    skipped      f (symbolic link or special file in the place \
             of a synced item, nothing changes here or on Box)"
        );
    }

    #[test]
    fn status_offers_the_option_that_works() {
        let mut cfg = both_directions();
        assert_eq!(
            resume_commands(&cfg, 0),
            "boxyncd resume   (or: boxyncd resume --from-box /b)"
        );
        assert_eq!(
            resume_commands(&cfg, 1),
            "boxyncd resume   (or: boxyncd resume --accept-missing /u)"
        );
        cfg.sync[1].local_path = "/u v".into();
        assert!(resume_commands(&cfg, 1).ends_with("--accept-missing '/u v')"));
        cfg.sync[1].local_path = "/u$(v)'s".into();
        assert!(resume_commands(&cfg, 1).ends_with(r"--accept-missing '/u$(v)'\''s')"));
        // Suspended, but no longer in the config.
        assert_eq!(
            resume_commands(&cfg, 7),
            "boxyncd resume   (or: boxyncd resume --from-box)"
        );
    }

    #[tokio::test]
    async fn resume_from_box_fails_for_upload_only_root() {
        let dir = tempfile::tempdir().unwrap();
        let _ = rustls_graviola::default_provider().install_default();
        let mut cfg = config::auth_only_config();
        cfg.auth.token_path = Some(dir.path().join("tokens.json"));
        cfg.sync.push(
            toml::from_str("local_path='/s'\nbox_folder_id='1'\ndirection='upload'").unwrap(),
        );
        let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!("./migrations").run(&pool).await.unwrap();
        let tokens = Arc::new(auth::TokenManager::new(&cfg).unwrap());
        let client = Arc::new(box_api::BoxClient::new(tokens));
        let engine = sync::SyncEngine::new(pool.clone(), client, cfg.clone());

        sync::state::suspend(&pool, 0, "test").await.unwrap();
        let exit = run_resume(&engine, &pool, &cfg, None, ResumeMode::FromBox).await;
        assert_eq!(exit, 1);
        assert!(sync::state::is_suspended(&pool, 0).await.unwrap());
    }

    #[test]
    fn dry_run_names_the_report_of_a_waiting_root() {
        let dir = tempfile::tempdir().unwrap();
        let mut root: config::SyncRoot =
            toml::from_str("local_path='/s'\nbox_folder_id='1'\nfilter_file='sub/f.txt'").unwrap();
        root.local_path = dir.path().to_path_buf();
        let report = dir.path().join("sub/f-report.txt");
        let text = waiting_preview(&root);
        assert!(text.starts_with("waiting for confirmation"), "{text}");
        assert!(text.contains(report.to_str().unwrap()), "{text}");
        assert!(text.contains("not written yet"), "{text}");

        std::fs::create_dir(dir.path().join("sub")).unwrap();
        std::fs::write(&report, b"r").unwrap();
        let text = waiting_preview(&root);
        assert!(text.ends_with(report.to_str().unwrap()), "{text}");
    }

    #[test]
    fn accept_missing_needs_a_target_and_excludes_from_box() {
        let parse = |args: &[&str]| {
            Cli::try_parse_from(["boxyncd", "resume"].iter().chain(args)).map(|c| c.command)
        };
        assert!(matches!(
            parse(&["--accept-missing", "/u"]),
            Ok(Command::Resume { target: Some(t), from_box: false, accept_missing: true })
                if t == "/u"
        ));
        assert!(parse(&["--accept-missing"]).is_err());
        assert!(parse(&["--accept-missing", "--from-box", "/u"]).is_err());
    }

    #[test]
    fn accepted_paths_are_named() {
        let cfg = both_directions();
        let missing: Vec<String> = (10..22).map(|i| format!("d/{i}.txt")).collect();
        let text = accepted_text(&cfg, 1, &missing);
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(
            lines[0],
            "/u: 12 tracked path(s) missing locally count as deleted. \
             The sync that follows deletes those inside the rules on Box:"
        );
        assert_eq!(lines[1], "  delete: d/10.txt");
        assert_eq!(lines[10..], ["  delete: d/19.txt", "  ... 10 of 12 shown"]);
        let text = accepted_text(&cfg, 1, &[]);
        assert!(text.contains("no tracked path is missing"), "{text}");
        assert!(
            !text.contains("nothing"),
            "the sync may still delete: {text}"
        );
    }

    #[test]
    fn resume_of_an_upload_only_root_warns_about_box_only_items() {
        let mut cfg = both_directions();
        assert_eq!(trash_notice(&cfg.sync[0]), None);
        let notice = trash_notice(&cfg.sync[1]).unwrap();
        assert!(notice.ends_with("go to the Box trash"), "{notice}");
        cfg.sync[1].filter_file = Some("f.txt".into());
        let notice = trash_notice(&cfg.sync[1]).unwrap();
        assert!(notice.ends_with("that the rules leave out"), "{notice}");
    }

    /// A suspended root on Box folder 1 that tracks "keep.txt" and
    /// "d/gone.txt"; both are on Box, only the first one exists locally.
    /// Returns the exit status of `resume --accept-missing`, the changes made
    /// on Box, and whether the root is still suspended.
    async fn run_accept_missing(
        direction: &str,
        prepare: impl FnOnce(&std::path::Path),
    ) -> (i32, Vec<String>, bool) {
        run_resume_mode(ResumeMode::AcceptMissing, direction, prepare).await
    }

    /// Like `run_accept_missing`, for any mode.
    async fn run_resume_mode(
        mode: ResumeMode,
        direction: &str,
        prepare: impl FnOnce(&std::path::Path),
    ) -> (i32, Vec<String>, bool) {
        let dir = tempfile::tempdir().unwrap();
        let _ = rustls_graviola::default_provider().install_default();
        let root = dir.path().join("root");
        std::fs::create_dir_all(root.join("d")).unwrap();
        std::fs::write(root.join("keep.txt"), b"k").unwrap();
        let sha1 = util::hash::compute_sha1(&root.join("keep.txt"))
            .await
            .unwrap();
        prepare(&root);

        let mut cfg = config::auth_only_config();
        cfg.auth.token_path = Some(dir.path().join("tokens.json"));
        let mut sync_root: config::SyncRoot =
            toml::from_str(&format!("local_path='/s'\nbox_folder_id='1'\n{direction}")).unwrap();
        sync_root.local_path = root;
        cfg.sync.push(sync_root);
        let pool = db::memory_db().await.unwrap();
        for (id, kind, path) in [
            ("k", "file", "keep.txt"),
            ("fd", "folder", "d"),
            ("g", "file", "d/gone.txt"),
        ] {
            sqlx::query(
                "INSERT INTO sync_entries
                 (sync_root_index, box_id, entry_type, relative_path, local_sha1, remote_sha1)
                 VALUES (0, ?, ?, ?, ?, ?)",
            )
            .bind(id)
            .bind(kind)
            .bind(path)
            .bind(&sha1)
            .bind(&sha1)
            .execute(&pool)
            .await
            .unwrap();
        }
        sync::state::suspend(&pool, 0, "test").await.unwrap();

        let item = |kind: &str, id: &str, name: &str| {
            serde_json::from_value(
                serde_json::json!({"type": kind, "id": id, "name": name, "sha1": sha1}),
            )
            .unwrap()
        };
        let tokens = Arc::new(auth::TokenManager::new(&cfg).unwrap());
        let client = Arc::new(box_api::BoxClient::new(tokens));
        *client.test_folders.lock().unwrap() = Some(
            [
                (
                    "1".into(),
                    vec![item("file", "k", "keep.txt"), item("folder", "fd", "d")],
                ),
                ("fd".into(), vec![item("file", "g", "gone.txt")]),
            ]
            .into(),
        );
        *client.test_writes.lock().unwrap() = Some(Vec::new());
        let engine = sync::SyncEngine::new(pool.clone(), client.clone(), cfg.clone());

        let exit = run_resume(&engine, &pool, &cfg, Some("0"), mode).await;
        let writes = client.test_writes.lock().unwrap().take().unwrap();
        let suspended = sync::state::is_suspended(&pool, 0).await.unwrap();
        (exit, writes, suspended)
    }

    const UPLOAD: &str = "direction='upload'";

    #[tokio::test]
    async fn accept_missing_deletes_on_box_and_releases_the_root() {
        let result = run_accept_missing(UPLOAD, |_| {}).await;
        assert_eq!(result, (0, vec!["delete file g".into()], false));
    }

    /// The sync does not follow symbolic links, so what is behind one is not
    /// back; neither does it take a folder for the tracked file.
    #[tokio::test]
    async fn plain_resume_needs_the_tracked_items() {
        let restore =
            |root: &std::path::Path| std::fs::write(root.join("d/gone.txt"), b"k").unwrap();
        let link = |root: &std::path::Path| {
            restore(root);
            let elsewhere = root.with_file_name("elsewhere");
            std::fs::rename(root.join("d"), &elsewhere).unwrap();
            std::os::unix::fs::symlink(&elsewhere, root.join("d")).unwrap();
        };
        let folder = |root: &std::path::Path| std::fs::create_dir(root.join("d/gone.txt")).unwrap();
        let resume = ResumeMode::Restored;

        let refused = (1, Vec::new(), true);
        for direction in [UPLOAD, ""] {
            assert_eq!(run_resume_mode(resume, direction, link).await, refused);
            assert_eq!(run_resume_mode(resume, direction, folder).await, refused);
            let (exit, _, suspended) = run_resume_mode(resume, direction, restore).await;
            assert_eq!((exit, suspended), (0, false));
        }
    }

    #[tokio::test]
    async fn accept_missing_refuses_an_unmounted_root() {
        let refused = (1, Vec::new(), true);
        let missing = |root: &std::path::Path| std::fs::remove_dir_all(root).unwrap();
        assert_eq!(run_accept_missing(UPLOAD, missing).await, refused);
        let empty = |root: &std::path::Path| {
            std::fs::remove_dir_all(root).unwrap();
            std::fs::create_dir(root).unwrap();
        };
        assert_eq!(run_accept_missing(UPLOAD, empty).await, refused);
        // Only a file the rules leave out: empty by the rules.
        let excluded = |root: &std::path::Path| {
            std::fs::remove_dir_all(root).unwrap();
            std::fs::create_dir(root).unwrap();
            std::fs::write(root.join("x.tmp"), b"x").unwrap();
        };
        let rules = "direction='upload'\nrules=['INC *','EXC *.tmp']";
        assert_eq!(run_accept_missing(rules, excluded).await, refused);
    }

    #[tokio::test]
    async fn accept_missing_refuses_a_two_way_or_waiting_root() {
        let refused = (1, Vec::new(), true);
        assert_eq!(run_accept_missing("", |_| {}).await, refused);
        let waiting = "direction='upload'\nfilter_file='f.txt'";
        assert_eq!(run_accept_missing(waiting, |_| {}).await, refused);
    }

    #[test]
    fn full_sync_covers_pending_work_of_its_roots() {
        let mut p = super::Pending::default();
        p.local.insert((0, "a.txt".into()));
        p.local.insert((1, "b.txt".into()));
        p.rescan.insert(0);
        p.rescan.insert(1);
        p.covered_by_full_sync(&[0]);
        assert_eq!(
            p.local.iter().cloned().collect::<Vec<_>>(),
            [(1, "b.txt".to_string())]
        );
        assert_eq!(p.rescan.iter().copied().collect::<Vec<_>>(), [1]);
        p.covered_by_full_sync(&[1]);
        assert!(p.is_empty());
    }
}
