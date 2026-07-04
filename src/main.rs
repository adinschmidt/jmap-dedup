use anyhow::Context;
use anyhow::Error;
use anyhow::Result;
use clap::builder::*;
use clap::*;
use directories::BaseDirs;
use directories::ProjectDirs;
use futures::lock::Mutex;
use futures::stream::{self, StreamExt};
use indicatif::{ProgressBar, ProgressStyle};
use jmap_client::client::Client;
use jmap_client::core::query::QueryResponse;
use jmap_client::core::response::MethodResponse;
use jmap_client::core::response::TaggedMethodResponse;
use jmap_client::core::session::Session;
use jmap_client::email::Property;
use jmap_client::email::query::Filter;
use jmap_client::mailbox::MailboxRights;
use jmap_client::*;
use jmap_client::{
    email::query::{Comparator, Filter as EmailFilter},
    mailbox::{Property as MailboxProperty, Role},
};
use std::collections::HashSet;
use std::dbg;
use std::env;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use tracing::{debug, error, info};
use tracing_subscriber::EnvFilter;
use tracing_subscriber::field::debug;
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
    #[arg(long, env = "JMAP_TOKEN")]
    jmap_secret: Option<String>,

    /// Dry run (don't actually delete anything)
    #[arg(long)]
    dry_run: bool,

    /// Sync only (don't check for duplicates)
    #[arg(long)]
    sync_only: bool,

    /// Data directory
    #[arg(long)]
    data_dir: Option<PathBuf>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = dotenv::dotenv();
    let args = Args::parse();

    // configure logging
    let console_layer = tracing_subscriber::fmt::layer()
        // .pretty()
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

    let secret = args
        .jmap_secret
        .context("Missing JMAP_TOKEN: Provide via --jmap-token, env var, or .env")?;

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

    // let client = Arc::new(tokio::sync::Mutex::new(
    let client = Arc::new(
        Client::new()
            .credentials(secret)
            .connect(args.service.url)
            .await?,
    );
    // ));
    let account_id = client.default_account_id();

    info!("Connected to {} account: {}", args.service, account_id);
    // make subfolder in data dir for this account
    let account_dir = data_dir.join(args.service.os_string).join(account_id);
    fs::create_dir_all(&account_dir).context("Couldn't write data.")?;

    // Get all mailboxes
    let mut request = client.build();
    let _get_req = request.get_mailbox().properties([
        MailboxProperty::Id,
        MailboxProperty::Role,
        MailboxProperty::TotalEmails,
        MailboxProperty::Name,
        MailboxProperty::ParentId,
        MailboxProperty::MyRights,
    ]);
    let mailboxes = request
        .send()
        .await?
        .unwrap_method_responses()
        .into_iter()
        .find_map(|mr| mr.unwrap_get_mailbox().ok())
        .ok_or(anyhow::anyhow!("Failed to get mailboxes"))?
        .take_list()
        .into_iter()
        .filter(|mb| {
            // skip empty mailboxes
            if mb.total_emails() == 0 {
                return false;
            }
            // skip trash
            if mb.role() == Role::Trash {
                return false;
            }
            // skip mailboxes without read/add/remove rights
            match mb.my_rights() {
                Some(rights) => {
                    rights.may_read_items() && rights.may_add_items() && rights.may_remove_items()
                }
                None => false,
            }
        })
        .collect::<Vec<_>>();

    // let inbox_id = mailboxes
    //     .iter()
    //     .find(|mb| mb.role() == Role::Inbox)
    //     .map(|mb| mb.id())
    //     .unwrap_or_default()
    //     .ok_or(anyhow::anyhow!("INBOX not found"))?
    //     .to_owned();
    // debug!(?inbox_id);

    let mailbox_lines: Vec<String> = mailboxes
        .iter()
        .map(|mailbox| {
            let id = mailbox.id().unwrap_or_default();
            let name = mailbox.name().unwrap_or_default();
            let num_emails = mailbox.total_emails();
            let parent_id = mailbox.parent_id().unwrap_or_default();
            let my_rights = mailbox.my_rights();

            // If you want to keep the debug logging, you can do it here or separately.
            // debug!(?id, ?parent_id, ?my_rights);

            format!("  {}: {} emails", name, num_emails)
        })
        .collect();

    info!(
        "Found {} non-empty mailboxes with read/add/remove rights:\n{}",
        mailboxes.len(),
        mailbox_lines.join("\n")
    );

    // get all email ids in all mailboxes
    let mut request = client.build();
    let _query_req = request.query_email();
    // .filter(EmailFilter::in_any_mailbox(
    //     mailboxes.iter().map(|mb| mb.id().unwrap_or_default()),
    // ))
    // .sort(vec![]);
    let ids = request
        .send()
        .await?
        .unwrap_method_responses()
        .into_iter()
        .find_map(|mr| mr.unwrap_query_email().ok())
        .ok_or(anyhow::anyhow!("Failed to get query response"))?
        .take_ids();

    info!(
        "Found {} email ids in {} mailboxes",
        ids.len(),
        mailboxes.len()
    );

    // Get the required bytes, batch 200 emails at a time.
    let num_batches = (ids.len() + 199) / 200;
    let pb = Arc::new(ProgressBar::new(ids.len() as u64));
    pb.set_style(
        ProgressStyle::default_bar()
            .template("{msg} [{bar:40.cyan/blue}] {pos}/{len} ({eta})")?
            .progress_chars("##-"),
    );
    pb.set_message("Fetching email sizes...");

    let required_bytes = stream::iter(ids.chunks(1000))
        .map(|chunk| {
            let client = client.clone();
            let pb = Arc::clone(&pb);
            async move {
                let mut request = client.build();
                let _get_req = request
                    .get_email()
                    .ids(chunk.to_vec())
                    .properties([Property::Size]);
                let total = request
                    .send()
                    .await?
                    .unwrap_method_responses()
                    .into_iter()
                    .find_map(|mr| mr.unwrap_get_email().ok())
                    .ok_or(anyhow::anyhow!("Failed to get query response"))?
                    .take_list()
                    .into_iter()
                    .map(|e| e.size() as u64) // Cast to u64 for consistency
                    .sum::<u64>();
                pb.inc(1000);
                Ok(total)
            }
        })
        .buffer_unordered(5usize) // Optional: for concurrency
        .fold(anyhow::Result::<u64>::Ok(0u64), {
            let pb = Arc::clone(&pb);
            move |acc: anyhow::Result<u64>, result: anyhow::Result<u64>| {
                let pb = Arc::clone(&pb);
                async move {
                    let acc = acc?;
                    let value = result?;
                    Ok(acc + value)
                }
            }
        })
        .await?;

    pb.finish_with_message("Done fetching email sizes");

    let required_mb = required_bytes as f64 / 1_000_000.0;
    info!("Required size: {:.2} MB", required_mb);

    // let required_bytes = stream::iter(mailboxes.iter().map(|mb| {
    //     // |mb| since iter() yields &Mailbox.
    //     // let client = client.clone(); // Clone if necessary (e.g., Arc<Client>).
    //     let client = client.clone();
    //     async move {
    //         let lock = client.lock().await;
    //         let mut request = lock.build();
    //         let _query_req = request
    //             .query_email()
    //             .filter(EmailFilter::in_mailbox(mb.id().unwrap_or_default()))
    //             .sort(vec![]);
    //         // .calculate_total(true);

    //         let ids = request
    //             .send()
    //             .await?
    //             .unwrap_method_responses()
    //             .into_iter()
    //             .find_map(|mr| mr.unwrap_query_email().ok())
    //             .ok_or(anyhow::anyhow!("Failed to get query response"))?
    //             .take_ids();

    //         let mut request = lock.build();
    //         let _get_req = request.get_email().ids(ids).properties([Property::Size]);
    //         let total = dbg!(request.send().await?.unwrap_method_responses())
    //             .into_iter()
    //             .find_map(|mr| mr.unwrap_get_email().ok())
    //             .ok_or(anyhow::anyhow!("Failed to get query response"))?
    //             .take_list()
    //             .into_iter()
    //             .map(|e| e.size())
    //             .sum::<usize>();

    //         total
    //             .try_into()
    //             .map_err(|e| anyhow::anyhow!("Failed to convert total: {}", e))
    //     }
    // }))
    // .buffer_unordered(5usize) // Optional: for concurrency
    // .fold(Ok(0u64), |acc: anyhow::Result<u64>, result| async move {
    //     let acc = acc?;
    //     let value: u64 = result?;
    //     Ok(acc + value)
    // })
    // .await?;

    // info!("Required bytes: {}", required_bytes);

    // // Get all emails in INBOX
    // let mut request = client.build();
    // let _query_req = request
    //     .query_email()
    //     .filter(EmailFilter::in_mailbox(&inbox_id))
    //     .sort(vec![])
    //     .calculate_total(true); // Request total count.
    // let total_count = request
    //     .send()
    //     .await?
    //     .unwrap_method_responses()
    //     .into_iter()
    //     .find_map(|mr| mr.unwrap_query_email().ok())
    //     .ok_or(anyhow::anyhow!("Failed to get query response"))?
    //     .total()
    //     .ok_or(anyhow::anyhow!("Failed to get total count"))?;
    // // .take_ids()
    // // .len();
    // info!("Total emails in INBOX: {}", total_count);

    Ok(())
}
