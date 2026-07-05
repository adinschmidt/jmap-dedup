use anyhow::Context;
use clap::Parser;
use directories::BaseDirs;
use futures::stream::{self, StreamExt, TryStreamExt};
use indicatif::{ProgressBar, ProgressStyle};
use jmap_client::client::Client;
use jmap_client::core::query::QueryResponse;
use jmap_client::core::response::{EmailGetResponse, EmailSetResponse, MailboxGetResponse};
use jmap_client::email::Property;
use jmap_client::email::query::Filter as EmailFilter;
use jmap_client::mailbox::{Property as MailboxProperty, Role};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt::Write as _;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use tracing::{debug, info, warn};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

mod service;

#[derive(Parser)]
struct Args {
    /// JMAP service to use
    #[clap(short, long, ignore_case = true, default_value = "fastmail")]
    service: service::JmapService,

    /// Log level
    #[clap(short, long, default_value = "info")]
    log_level: tracing_subscriber::filter::LevelFilter,

    /// JMAP token
    #[arg(long, env = "JMAP_TOKEN", hide_env_values = true)]
    jmap_token: Option<String>,

    /// Dry run (don't actually delete anything)
    #[arg(long)]
    dry_run: bool,

    /// Sync only (don't check for duplicates)
    #[arg(long)]
    sync_only: bool,

    /// Only act on the first N duplicate groups (largest first)
    #[arg(long)]
    limit: Option<usize>,

    /// Data directory
    #[arg(long)]
    data_dir: Option<PathBuf>,
}

/// The properties of an email that survive a provider-to-provider import,
/// plus what we need to report on it and act on it.
struct EmailMeta {
    id: String,
    message_id: Option<String>,
    subject: String,
    from: String,
    sent_at: Option<i64>,
    received_at: Option<i64>,
    size: u64,
    preview: String,
    mailbox_ids: Vec<String>,
    keywords: Vec<String>,
}

struct EmailUpdate {
    id: String,
    mailbox_ids: Vec<String>,
    keywords: Option<Vec<String>>,
}

/// Collapse all whitespace runs to single spaces so re-encoded copies compare equal.
fn normalize(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Duplicate-detection key. Provider imports preserve the message itself
/// (Message-ID, Date, subject, body) but change receivedAt, size and blob,
/// so the key is built only from import-stable fields. The preview is the
/// server's decoded-text excerpt of the body, which acts as a cheap content
/// check that ignores transfer-encoding differences.
fn dedup_key(meta: &EmailMeta) -> Option<String> {
    const SEP: char = '\x1f';
    let subject = normalize(&meta.subject);
    let preview: String = normalize(&meta.preview).chars().take(128).collect();
    match (&meta.message_id, meta.sent_at) {
        (Some(mid), sent_at) => Some(format!(
            "mid{SEP}{mid}{SEP}{}{SEP}{subject}{SEP}{preview}",
            sent_at.unwrap_or(0)
        )),
        // Without a Message-ID, require a Date header; sender + date +
        // subject + body preview is otherwise too weak a key.
        (None, Some(sent_at)) => Some(format!(
            "from{SEP}{}{SEP}{sent_at}{SEP}{subject}{SEP}{preview}",
            meta.from
        )),
        (None, None) => None,
    }
}

fn fmt_ts(ts: Option<i64>) -> String {
    ts.and_then(|t| chrono::DateTime::from_timestamp(t, 0))
        .map(|dt| dt.format("%Y-%m-%d %H:%M").to_string())
        .unwrap_or_else(|| "unknown".to_string())
}

fn fmt_mb(bytes: u64) -> String {
    format!("{:.2} MB", bytes as f64 / 1_000_000.0)
}

fn progress_bar(len: u64, msg: &'static str) -> anyhow::Result<ProgressBar> {
    let pb = ProgressBar::new(len);
    pb.set_style(
        ProgressStyle::default_bar()
            .template("{msg} [{bar:40.cyan/blue}] {pos}/{len} ({eta})")?
            .progress_chars("##-"),
    );
    pb.set_message(msg);
    Ok(pb)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = dotenv::dotenv();
    let args = Args::parse();

    // configure logging
    let console_layer = tracing_subscriber::fmt::layer()
        .with_file(false)
        .with_target(false)
        .with_level(true);
    let filter = tracing_subscriber::EnvFilter::builder()
        .with_default_directive(tracing_subscriber::filter::LevelFilter::INFO.into())
        .parse_lossy(format!("jmap_dedup={0}", args.log_level).as_str());
    tracing_subscriber::registry()
        .with(filter)
        .with(console_layer)
        .init();
    debug!("Logging configured");

    let token = args
        .jmap_token
        .context("Missing JMAP token: provide via --jmap-token, the JMAP_TOKEN env var, or .env")?;

    if args.dry_run {
        info!("Dry run: no changes will be made");
    }

    // get data dir if specified, otherwise default to one given by directories crate
    let data_dir: PathBuf = match args.data_dir {
        Some(dir) => dir,
        None => {
            let basedirs =
                BaseDirs::new().ok_or_else(|| anyhow::anyhow!("Failed to get base dirs"))?;
            let mut data_dir = basedirs.data_local_dir().to_path_buf();
            data_dir.push("jmap-dedup");
            data_dir
        }
    };
    debug!(?data_dir);

    debug!("Connecting to {}", args.service);

    let client = Arc::new(
        Client::new()
            .credentials(token)
            .connect(args.service.url)
            .await?,
    );
    let account_id = client.default_account_id();

    info!("Connected to {} account: {}", args.service, account_id);
    // make subfolder in data dir for this account
    let account_dir = data_dir.join(args.service.os_string).join(account_id);
    fs::create_dir_all(&account_dir).context("Couldn't create account data directory")?;

    // Get all mailboxes
    let mut request = client.build();
    request.get_mailbox().properties([
        MailboxProperty::Id,
        MailboxProperty::Role,
        MailboxProperty::TotalEmails,
        MailboxProperty::Name,
        MailboxProperty::ParentId,
        MailboxProperty::MyRights,
    ]);
    let all_mailboxes = request
        .send_single::<MailboxGetResponse>()
        .await
        .context("Mailbox/get failed")?
        .take_list();

    // Partition into mailboxes we can work with and ones we must leave alone
    // (Trash, or missing read/add/remove rights).
    let (mailboxes, excluded): (Vec<_>, Vec<_>) = all_mailboxes.into_iter().partition(|mb| {
        mb.role() != Role::Trash
            && mb.my_rights().is_some_and(|rights| {
                rights.may_read_items() && rights.may_add_items() && rights.may_remove_items()
            })
    });
    let excluded_ids: Vec<String> = excluded
        .iter()
        .filter_map(|mb| mb.id().map(str::to_owned))
        .collect();
    debug!(?excluded_ids);

    let trash_id: Option<String> = excluded
        .iter()
        .find(|mb| mb.role() == Role::Trash)
        .and_then(|mb| mb.id().map(str::to_owned));
    // Excluded mailboxes other than Trash: we can't remove emails from these,
    // so any duplicate that lives in one must be left alone entirely.
    let untouchable_ids: HashSet<&str> = excluded_ids
        .iter()
        .map(String::as_str)
        .filter(|id| Some(*id) != trash_id.as_deref())
        .collect();

    let mailbox_names: HashMap<&str, &str> = mailboxes
        .iter()
        .chain(excluded.iter())
        .filter_map(|mb| Some((mb.id()?, mb.name().unwrap_or_default())))
        .collect();

    let mailbox_lines: Vec<String> = mailboxes
        .iter()
        .filter(|mb| mb.total_emails() > 0)
        .map(|mb| {
            format!(
                "  {}: {} emails",
                mb.name().unwrap_or_default(),
                mb.total_emails()
            )
        })
        .collect();

    info!(
        "Found {} mailboxes with read/add/remove rights ({} non-empty):\n{}",
        mailboxes.len(),
        mailbox_lines.len(),
        mailbox_lines.join("\n")
    );

    // Get all email ids outside the excluded mailboxes, paginating since
    // servers cap the number of ids returned per Email/query call.
    let mut ids: Vec<String> = Vec::new();
    let total = loop {
        let mut request = client.build();
        request
            .query_email()
            .filter(EmailFilter::in_mailbox_other_than(
                excluded_ids.iter().cloned(),
            ))
            .position(ids.len() as i32)
            .calculate_total(true);
        let mut response = request
            .send_single::<QueryResponse>()
            .await
            .context("Email/query failed")?;
        let total = response
            .total()
            .context("Server did not return a total for Email/query")?;
        let batch = response.take_ids();
        if batch.is_empty() {
            break total;
        }
        ids.extend(batch);
        if ids.len() >= total {
            break total;
        }
    };
    if ids.len() != total {
        warn!(
            "Server reported {} total emails but returned {} ids",
            total,
            ids.len()
        );
    }

    info!("Found {} email ids", ids.len());

    // Fetch import-stable metadata for every email, batching as many emails
    // per Email/get call as the server allows.
    let chunk_size = client
        .session()
        .core_capabilities()
        .map(|c| c.max_objects_in_get())
        .unwrap_or(500)
        .max(1);
    let pb = Arc::new(progress_bar(ids.len() as u64, "Fetching email metadata...")?);

    let metas: Vec<EmailMeta> = stream::iter(ids.chunks(chunk_size))
        .map(|chunk| {
            let client = Arc::clone(&client);
            let pb = Arc::clone(&pb);
            async move {
                let mut request = client.build();
                request.get_email().ids(chunk.to_vec()).properties([
                    Property::Id,
                    Property::MessageId,
                    Property::Subject,
                    Property::From,
                    Property::SentAt,
                    Property::ReceivedAt,
                    Property::Size,
                    Property::Preview,
                    Property::MailboxIds,
                    Property::Keywords,
                ]);
                let batch: Vec<EmailMeta> = request
                    .send_single::<EmailGetResponse>()
                    .await
                    .context("Email/get failed")?
                    .take_list()
                    .iter()
                    .filter_map(|e| {
                        Some(EmailMeta {
                            id: e.id()?.to_owned(),
                            message_id: e
                                .message_id()
                                .filter(|m| !m.is_empty())
                                .map(|m| m.join(",")),
                            subject: e.subject().unwrap_or_default().to_owned(),
                            from: e
                                .from()
                                .and_then(|f| f.first())
                                .map(|a| a.email().to_lowercase())
                                .unwrap_or_default(),
                            sent_at: e.sent_at(),
                            received_at: e.received_at(),
                            size: e.size() as u64,
                            preview: e.preview().unwrap_or_default().to_owned(),
                            mailbox_ids: e
                                .mailbox_ids()
                                .into_iter()
                                .map(str::to_owned)
                                .collect(),
                            keywords: e.keywords().into_iter().map(str::to_owned).collect(),
                        })
                    })
                    .collect();
                pb.inc(chunk.len() as u64);
                Ok::<_, anyhow::Error>(batch)
            }
        })
        .buffer_unordered(5)
        .try_fold(
            Vec::with_capacity(ids.len()),
            |mut acc, batch| async move {
                acc.extend(batch);
                Ok(acc)
            },
        )
        .await?;

    pb.finish_with_message("Done fetching email metadata");

    let total_bytes = metas.iter().map(|m| m.size).sum::<u64>();
    info!(
        "Fetched metadata for {} emails ({})",
        metas.len(),
        fmt_mb(total_bytes)
    );

    if args.sync_only {
        info!("Sync only: skipping duplicate detection");
        return Ok(());
    }

    // Group emails by their import-stable key; any group with more than one
    // member is a set of duplicates.
    let mut groups: HashMap<String, Vec<usize>> = HashMap::new();
    let mut unkeyed = 0usize;
    for (i, meta) in metas.iter().enumerate() {
        match dedup_key(meta) {
            Some(key) => groups.entry(key).or_default().push(i),
            None => unkeyed += 1,
        }
    }
    if unkeyed > 0 {
        debug!(
            "{} emails lack both a Message-ID and a Date header and were not considered",
            unkeyed
        );
    }

    // Within each group pick the original as the keeper; everything after it
    // is redundant. Prefer copies the server hasn't marked $imported (Fastmail
    // preserves receivedAt on import, so received time alone can't tell an
    // import from its original), then the earliest-received copy.
    let is_imported = |i: &usize| metas[*i].keywords.iter().any(|k| k == "$imported");
    let mut dup_groups: Vec<Vec<usize>> = groups
        .into_values()
        .filter(|members| members.len() > 1)
        .collect();
    for members in &mut dup_groups {
        members.sort_by_key(|i| {
            (
                is_imported(i),
                metas[*i].received_at.unwrap_or(i64::MAX),
                metas[*i].id.clone(),
            )
        });
    }

    // Leave a group alone if any redundant copy sits in a mailbox we can't
    // remove it from.
    let mut skipped_untouchable = 0usize;
    dup_groups.retain(|members| {
        let untouchable = members[1..].iter().any(|&i| {
            metas[i]
                .mailbox_ids
                .iter()
                .any(|id| untouchable_ids.contains(id.as_str()))
        });
        if untouchable {
            skipped_untouchable += 1;
        }
        !untouchable
    });

    // Largest reclaimable groups first.
    let group_dup_bytes =
        |members: &[usize]| members[1..].iter().map(|&i| metas[i].size).sum::<u64>();
    dup_groups.sort_by_key(|members| std::cmp::Reverse(group_dup_bytes(members)));

    let dup_copies: usize = dup_groups.iter().map(|members| members.len() - 1).sum();
    let dup_bytes: u64 = dup_groups
        .iter()
        .map(|members| group_dup_bytes(members))
        .sum();

    if skipped_untouchable > 0 {
        warn!(
            "Skipped {} duplicate groups with copies in mailboxes we lack rights to modify",
            skipped_untouchable
        );
    }

    if dup_groups.is_empty() {
        info!("No duplicates found");
        return Ok(());
    }

    // Write the full report before touching anything.
    let mut report = String::new();
    writeln!(
        report,
        "jmap-dedup report — {}\n{} duplicate groups, {} redundant copies, {} reclaimable\n",
        chrono::Utc::now().format("%Y-%m-%d %H:%M:%S UTC"),
        dup_groups.len(),
        dup_copies,
        fmt_mb(dup_bytes)
    )?;
    for (n, members) in dup_groups.iter().enumerate() {
        let first = &metas[members[0]];
        writeln!(
            report,
            "Group {} — {} redundant copies, {} reclaimable",
            n + 1,
            members.len() - 1,
            fmt_mb(group_dup_bytes(members))
        )?;
        writeln!(report, "  Subject: {}", first.subject)?;
        writeln!(
            report,
            "  From: {}  Sent: {}  Message-ID: {}",
            first.from,
            fmt_ts(first.sent_at),
            first.message_id.as_deref().unwrap_or("(none)")
        )?;
        for (pos, &i) in members.iter().enumerate() {
            let meta = &metas[i];
            let mailboxes = meta
                .mailbox_ids
                .iter()
                .map(|id| *mailbox_names.get(id.as_str()).unwrap_or(&id.as_str()))
                .collect::<Vec<_>>()
                .join(", ");
            let mut keywords: Vec<&str> = meta.keywords.iter().map(String::as_str).collect();
            keywords.sort_unstable();
            writeln!(
                report,
                "  {} {} (received {}, {}) in [{}] keywords [{}]",
                if pos == 0 { "KEEP " } else { "TRASH" },
                meta.id,
                fmt_ts(meta.received_at),
                fmt_mb(meta.size),
                mailboxes,
                keywords.join(", ")
            )?;
        }
        writeln!(report)?;
    }
    let report_path = account_dir.join("duplicates-report.txt");
    fs::write(&report_path, &report).context("Couldn't write duplicates report")?;

    info!(
        "Found {} duplicate groups: {} redundant copies, {} reclaimable",
        dup_groups.len(),
        dup_copies,
        fmt_mb(dup_bytes)
    );
    info!("Full report written to {}", report_path.display());

    // Show the biggest few groups inline.
    for (n, members) in dup_groups.iter().take(5).enumerate() {
        let first = &metas[members[0]];
        let subject: String = normalize(&first.subject).chars().take(60).collect();
        info!(
            "  Group {}: {} copies of \"{}\" from {} ({})",
            n + 1,
            members.len(),
            subject,
            first.from,
            fmt_mb(group_dup_bytes(members))
        );
    }

    if args.dry_run {
        info!("Dry run: stopping before any changes. Review the report and re-run without --dry-run to apply.");
        return Ok(());
    }

    let trash_id = trash_id.context("No Trash mailbox found; refusing to remove duplicates")?;

    let act_groups: &[Vec<usize>] = match args.limit {
        Some(n) => {
            let n = n.min(dup_groups.len());
            info!(
                "Limiting to the first {} of {} duplicate groups",
                n,
                dup_groups.len()
            );
            &dup_groups[..n]
        }
        None => &dup_groups,
    };
    let act_copies: usize = act_groups.iter().map(|members| members.len() - 1).sum();
    let act_bytes: u64 = act_groups
        .iter()
        .map(|members| group_dup_bytes(members))
        .sum();

    // Build the updates: merge every copy's mailboxes and keywords onto the
    // keeper, then move the redundant copies to Trash (never destroy).
    let mut updates: Vec<EmailUpdate> = Vec::new();
    for members in act_groups {
        let keeper = &metas[members[0]];
        let mut merged_mailboxes: BTreeSet<&str> = members
            .iter()
            .flat_map(|&i| metas[i].mailbox_ids.iter().map(String::as_str))
            .filter(|id| *id != trash_id)
            .collect();
        merged_mailboxes.extend(keeper.mailbox_ids.iter().map(String::as_str));
        // Merge keywords, but never let the keeper *gain* $imported from a
        // trashed copy (it keeps its own if it already has it).
        let mut merged_keywords: BTreeSet<&str> = members
            .iter()
            .flat_map(|&i| metas[i].keywords.iter().map(String::as_str))
            .filter(|k| *k != "$imported")
            .collect();
        merged_keywords.extend(keeper.keywords.iter().map(String::as_str));

        let keeper_mailboxes: BTreeSet<&str> =
            keeper.mailbox_ids.iter().map(String::as_str).collect();
        let keeper_keywords: BTreeSet<&str> =
            keeper.keywords.iter().map(String::as_str).collect();
        if merged_mailboxes != keeper_mailboxes || merged_keywords != keeper_keywords {
            updates.push(EmailUpdate {
                id: keeper.id.clone(),
                mailbox_ids: merged_mailboxes.iter().map(|s| s.to_string()).collect(),
                keywords: (merged_keywords != keeper_keywords)
                    .then(|| merged_keywords.iter().map(|s| s.to_string()).collect()),
            });
        }
        for &i in &members[1..] {
            updates.push(EmailUpdate {
                id: metas[i].id.clone(),
                mailbox_ids: vec![trash_id.clone()],
                keywords: None,
            });
        }
    }

    let set_chunk_size = client
        .session()
        .core_capabilities()
        .map(|c| c.max_objects_in_set())
        .unwrap_or(500)
        .max(1);
    let pb = progress_bar(updates.len() as u64, "Applying changes...")?;
    let mut failed: Vec<String> = Vec::new();
    for chunk in updates.chunks(set_chunk_size) {
        let mut request = client.build();
        {
            let set = request.set_email();
            for update in chunk {
                let email = set.update(&update.id);
                email.mailbox_ids(update.mailbox_ids.iter());
                if let Some(keywords) = &update.keywords {
                    email.keywords(keywords.iter());
                }
            }
        }
        let response = request
            .send_single::<EmailSetResponse>()
            .await
            .context("Email/set failed")?;
        if let Some(not_updated) = response.not_updated_ids() {
            failed.extend(not_updated.cloned());
        }
        pb.inc(chunk.len() as u64);
    }
    pb.finish_with_message("Done applying changes");

    if failed.is_empty() {
        info!(
            "Moved {} redundant copies to Trash across {} groups, reclaiming {}",
            act_copies,
            act_groups.len(),
            fmt_mb(act_bytes)
        );
    } else {
        warn!(
            "{} of {} updates failed; first few: {:?}",
            failed.len(),
            updates.len(),
            &failed[..failed.len().min(5)]
        );
    }

    Ok(())
}
