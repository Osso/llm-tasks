use clap::{Parser, Subcommand};
use std::path::PathBuf;

#[derive(Parser)]
#[command(name = "lt", about = "Persistent task store for LLM agents")]
pub struct Cli {
    /// Use this local database (also LT_DB) instead of the shared server.
    /// Default path for init and serve: ~/.local/share/llm-tasks/tasks.db
    #[arg(long, global = true)]
    pub db: Option<PathBuf>,

    /// Actor identity for audit trail
    #[arg(long, global = true)]
    pub actor: Option<String>,

    /// Output as JSON
    #[arg(long, global = true, default_value_t = false)]
    pub json: bool,

    #[command(subcommand)]
    pub command: Command,
}

impl Cli {
    /// `init`, `--db` and `LT_DB` select a local database; otherwise the shared server is used.
    pub fn uses_local_database(&self) -> bool {
        matches!(self.command, Command::Init)
            || self.db.is_some()
            || std::env::var_os("LT_DB").is_some()
    }

    pub fn db_path(&self) -> PathBuf {
        if let Some(p) = &self.db {
            return p.clone();
        }
        if let Ok(p) = std::env::var("LT_DB") {
            return PathBuf::from(p);
        }
        let data_dir = dirs::data_dir().unwrap_or_else(|| PathBuf::from("."));
        data_dir.join("llm-tasks").join("tasks.db")
    }

    pub fn actor(&self) -> String {
        if let Some(a) = &self.actor {
            return a.clone();
        }
        if let Ok(a) = std::env::var("LT_ACTOR") {
            return a;
        }
        "unknown".to_string()
    }
}

#[derive(Subcommand)]
pub enum Command {
    /// Initialize the database
    Init,

    /// Create a new task
    Create {
        /// Task title
        title: String,
        /// Task description
        #[arg(short, long)]
        description: Option<String>,
        /// Priority (0=none, 1=low, 2=medium, 3=high)
        #[arg(short, long, default_value_t = 0)]
        priority: u8,
        /// Due time, RFC 3339 with offset (e.g. 2026-11-15T09:00:00-06:00); makes the task a reminder
        #[arg(long)]
        due: Option<String>,
        /// Project slug (required), e.g. wow-ui-sim
        #[arg(long, env = "LT_PROJECT")]
        project: String,
    },

    /// List tasks
    List {
        /// Filter by status
        #[arg(short, long)]
        status: Option<String>,
        /// Filter by assignee
        #[arg(short, long)]
        assignee: Option<String>,
        /// Filter by project
        #[arg(long)]
        project: Option<String>,
    },

    /// Show unblocked tasks ready for work
    Ready,

    /// Show open tasks whose due time has passed and is not yet delivered
    Due,

    /// Mark a due reminder as delivered
    Delivered {
        /// Task ID
        id: String,
        /// The due_at value of the delivered reminder; a changed due time is rejected
        due_at: String,
    },

    /// Show the events of all tasks after an event ID, oldest first
    Events {
        /// Last event ID already seen
        #[arg(long, default_value_t = 0)]
        after: i64,
    },

    /// Show task details
    Show {
        /// Task ID
        id: String,
    },

    /// Claim a task atomically; without an ID, claim the best ready task
    Claim {
        /// Task ID; omit to claim the highest-priority ready task
        id: Option<String>,
        /// Project that owns the task; required for every claim
        #[arg(long, env = "LT_PROJECT")]
        project: Option<String>,
    },

    /// Update a task
    Update {
        /// Task ID
        id: String,
        /// New status
        #[arg(short, long)]
        status: Option<String>,
        /// New priority
        #[arg(short, long)]
        priority: Option<u8>,
        /// New title
        #[arg(short, long)]
        title: Option<String>,
        /// New description
        #[arg(short, long)]
        description: Option<String>,
        /// New due time, RFC 3339 with offset; "" clears it. Clears the delivery mark
        #[arg(long)]
        due: Option<String>,
        /// Move the task to another project
        #[arg(long)]
        project: Option<String>,
        /// Reassign the task; "" clears the assignee so the task can be claimed again
        #[arg(long)]
        assignee: Option<String>,
    },

    /// Close a task
    Close {
        /// Task ID
        id: String,
    },

    /// Manage dependencies
    Dep {
        #[command(subcommand)]
        command: DepCommand,
    },

    /// Add a comment to a task
    Comment {
        /// Task ID
        id: String,
        /// Comment text
        content: String,
    },

    /// Attach a file (max 50 MiB) to a task
    Attach {
        /// Task ID
        id: String,
        /// File to upload
        path: PathBuf,
        /// Stored name (default: the file name)
        #[arg(long)]
        name: Option<String>,
        /// Content type (default: guessed from the extension)
        #[arg(long)]
        mime: Option<String>,
    },

    /// List a task's attachments
    Attachments {
        /// Task ID
        id: String,
    },

    /// Download an attachment
    Attachment {
        /// Attachment ID
        id: i64,
        /// Write to this file instead of stdout
        #[arg(short, long)]
        output: Option<PathBuf>,
    },

    /// Show a task's walkthrough and the user's answers as JSON, or replace its steps
    Walkthrough {
        /// Task ID
        id: String,
        /// JSON array of steps, or - for stdin. Attach the pictures or videos (MP4, WebM) first:
        /// [{"id","title","kind":"picture|drawing|not_shown","question","note"?,"attachment_id"?,
        /// "areas"?:[{"label","x","y","width","height","to"}]}]; areas in fractions of the picture
        #[arg(long)]
        steps: Option<String>,
    },

    /// Ask structured questions on a task; it is not ready until they are answered
    Ask {
        /// Task ID
        id: String,
        /// JSON array in the ask_questions shape, or - for stdin:
        /// [{"question","header"?,"options"?:[{"label","description"?}],"multiSelect"?}]
        questions: String,
    },

    /// List a task's question sets and answers
    Questions {
        /// Task ID
        id: String,
    },

    /// Answer a question set
    Answer {
        /// Question set ID
        id: i64,
        /// JSON object {"<question text>": "<answer>"} covering every question, or - for stdin
        answers: String,
    },

    /// Show task event history
    History {
        /// Task ID
        id: String,
    },

    /// Print a Markdown link that opens an item in Pi Desktop; works offline
    Link {
        #[command(subcommand)]
        target: LinkTarget,
    },

    /// Call a route of the shared server's HTTP API and print the response body
    Api {
        /// HTTP method, e.g. GET or PATCH
        method: String,
        /// Route with optional query, e.g. /requests?project=wow-ui-sim
        path: String,
        /// JSON body, or - for stdin
        #[arg(short, long)]
        data: Option<String>,
        /// Also print the status of a successful response on stderr, e.g. "HTTP 201 Created"
        #[arg(long)]
        status: bool,
    },

    /// Serve the HTTP API for remote clients
    Serve {
        /// Loopback address to bind; publish it through a TLS-terminating proxy
        #[arg(long, default_value = "127.0.0.1:8095")]
        addr: std::net::SocketAddr,
        /// File with one accepted bearer token per line
        #[arg(long)]
        token_file: PathBuf,
        /// Markdown served at GET /rules (404 when unset)
        #[arg(long)]
        rules_file: Option<PathBuf>,
        /// Also serve the web dashboard and the API WITHOUT bearer auth on this
        /// address; bind it only to a network-restricted interface (WireGuard)
        #[arg(long)]
        ui_addr: Option<std::net::SocketAddr>,
    },
}

#[derive(Subcommand)]
pub enum DepCommand {
    /// Add a blocking dependency
    Add {
        /// Task that is blocked
        id: String,
        /// Task that blocks it
        blocker: String,
    },
    /// Remove a dependency
    Rm {
        /// Task that was blocked
        id: String,
        /// Task that was blocking
        blocker: String,
    },
}

#[derive(Subcommand)]
pub enum LinkTarget {
    /// Link to a task
    Task {
        /// Task ID, e.g. lt-4612
        #[arg(value_parser = parse_task_id)]
        id: String,
    },
    /// Link to an original request
    Request {
        /// Request ID, e.g. req-3609054924bcdaed8cef52591991a40a
        #[arg(value_parser = parse_request_id)]
        id: String,
    },
    /// Link to the walkthrough of a task
    Walkthrough {
        /// Task ID, e.g. lt-4612
        #[arg(value_parser = parse_task_id)]
        id: String,
    },
}

impl LinkTarget {
    pub fn markdown(&self) -> String {
        match self {
            Self::Task { id } => format!("[{id}](pi://task/{id})"),
            Self::Request { id } => format!("[{id}](pi://request/{id})"),
            Self::Walkthrough { id } => format!("[Walk Through](pi://walkthrough/{id})"),
        }
    }
}

fn parse_task_id(id: &str) -> Result<String, String> {
    parse_id(id, "lt-")
}

fn parse_request_id(id: &str) -> Result<String, String> {
    parse_id(id, "req-")
}

/// Pi Desktop takes the ID literally, so it must not need URL encoding.
fn parse_id(id: &str, prefix: &str) -> Result<String, String> {
    let is_literal = |c: char| c.is_ascii_alphanumeric() || c == '-' || c == '_';
    match id.strip_prefix(prefix) {
        Some(rest) if !rest.is_empty() && rest.chars().all(is_literal) => Ok(id.to_owned()),
        _ => Err(format!(
            "expected {prefix} and then ASCII letters, digits, - or _"
        )),
    }
}
