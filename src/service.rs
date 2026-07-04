use anyhow::Context;
use anyhow::Error;
use anyhow::Result;
use clap::builder::*;
use clap::*;
use directories::BaseDirs;
use directories::ProjectDirs;
use futures::lock::Mutex;
use futures::stream::{self, StreamExt};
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
use std::fmt::Display;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use tracing::{debug, error, info};
use tracing_subscriber::EnvFilter;
use tracing_subscriber::field::debug;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

#[derive(Clone, Copy, Debug)]
pub struct JmapService {
    /// Readable name of the service
    pub display_name: &'static str,
    /// String used to match the service in the command line
    pub parsed_name: &'static str,
    /// OS string used to create directories/files
    pub os_string: &'static str,
    /// URL of the JMAP service
    pub url: &'static str,
}

impl ValueEnum for JmapService {
    fn value_variants<'a>() -> &'a [Self] {
        static OPTIONS: &[JmapService] = &[JmapService {
            display_name: "Fastmail",
            parsed_name: "fastmail",
            os_string: "fastmail",
            url: "https://api.fastmail.com/jmap/session",
        }];
        OPTIONS
    }

    fn to_possible_value(&self) -> Option<PossibleValue> {
        Some(PossibleValue::new(self.parsed_name).help(self.display_name))
    }
}

impl Display for JmapService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.display_name)
    }
}
