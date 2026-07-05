use clap::ValueEnum;
use clap::builder::PossibleValue;
use std::fmt::Display;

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
