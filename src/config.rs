use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

use clap::Parser;

#[derive(Debug, Clone, Parser)]
#[command(
    name = "zgateway",
    version,
    about = "Lean single-bot Telegram cloud-first + MTProto fallback gateway over a Unix domain socket"
)]
pub struct Cli {
    /// Path to the Unix domain socket to listen on.
    #[arg(long, env = "ZGATEWAY_SOCKET", default_value = "./api.sock")]
    pub socket: PathBuf,

    /// Directory for persistent state (cursor.sqlite, bot.grammers.session, lock).
    #[arg(long, env = "ZGATEWAY_STATE_DIR", default_value = ".")]
    pub state_dir: PathBuf,

    /// Telegram Bot API token (<bot_id>:<secret>).
    #[arg(long, env = "ZGATEWAY_BOT_TOKEN")]
    pub token: Option<String>,

    /// Expected numeric bot ID. Parsed from token prefix before ':' if omitted.
    #[arg(long, env = "ZGATEWAY_BOT_ID")]
    pub bot_id: Option<i64>,

    /// Optional expected bot username (without '@') for identity verification and /status output.
    #[arg(long, env = "ZGATEWAY_IDENTITY")]
    pub identity: Option<String>,

    /// Comma-separated allowlist of private user IDs permitted to interact with the bot.
    #[arg(long, env = "ZGATEWAY_ALLOW_FROM")]
    pub allow_from: Option<String>,

    /// Telegram MTProto application api_id (falls back to TELEGRAM_API_ID).
    #[arg(long, env = "ZGATEWAY_API_ID")]
    pub api_id: Option<i32>,

    /// Telegram MTProto application api_hash (falls back to TELEGRAM_API_HASH).
    #[arg(long, env = "ZGATEWAY_API_HASH")]
    pub api_hash: Option<String>,

    /// Convenience loader: path to a cc-connect/zconnect config.toml file.
    #[arg(long, env = "ZGATEWAY_CC_CONNECT_CONFIG")]
    pub cc_connect_config: Option<PathBuf>,

    /// Project name inside --cc-connect-config to load token & allow_from from.
    #[arg(long, env = "ZGATEWAY_PROJECT")]
    pub project: Option<String>,

    /// Convenience loader: path to an env file containing TELEGRAM_API_ID and TELEGRAM_API_HASH.
    #[arg(long, env = "ZGATEWAY_API_ENV_FILE")]
    pub api_env_file: Option<PathBuf>,

    /// Optional user ID to query with bots.getBotMenuButton during /status?check=1.
    #[arg(long, env = "ZGATEWAY_CHECK_MENU_USER")]
    pub check_menu_user: Option<i64>,

    /// Optional expected menu button text during /status?check=1.
    #[arg(long, env = "ZGATEWAY_CHECK_MENU_TEXT")]
    pub check_menu_text: Option<String>,

    /// Optional expected menu button URL during /status?check=1.
    #[arg(long, env = "ZGATEWAY_CHECK_MENU_URL")]
    pub check_menu_url: Option<String>,

    /// Base URL for the official Telegram Bot API (for testing or custom endpoints).
    #[arg(
        long,
        env = "ZGATEWAY_CLOUD_BASE_URL",
        default_value = "https://api.telegram.org"
    )]
    pub cloud_base_url: String,
}

#[derive(Debug, Clone)]
pub struct CheckMenuConfig {
    pub user_id: i64,
    pub expected_text: Option<String>,
    pub expected_url: Option<String>,
}

#[derive(Debug, Clone)]
pub struct Config {
    pub socket: PathBuf,
    pub state_dir: PathBuf,
    pub token: String,
    pub bot_id: i64,
    pub identity: Option<String>,
    pub allow_from: HashSet<i64>,
    pub api_id: i32,
    pub api_hash: String,
    pub check_menu: Option<CheckMenuConfig>,
    pub cloud_base_url: String,
}

impl Config {
    pub fn from_cli(cli: Cli) -> Result<Self, String> {
        let mut token = cli.token.filter(|s| !s.trim().is_empty());
        let mut allow_from = match cli.allow_from.filter(|s| !s.trim().is_empty()) {
            Some(csv) => Some(parse_allow_from_csv(&csv)?),
            None => None,
        };

        if let Some(cfg_path) = &cli.cc_connect_config {
            let project_name = cli.project.as_deref().ok_or_else(|| {
                "--project is required when --cc-connect-config is provided".to_string()
            })?;
            let (cfg_token, cfg_allow) = load_cc_connect_project(cfg_path, project_name)?;
            if token.is_none() {
                token = Some(cfg_token);
            }
            if allow_from.is_none() {
                allow_from = Some(cfg_allow);
            }
        }

        let mut api_id = cli.api_id.or_else(|| {
            std::env::var("TELEGRAM_API_ID")
                .ok()
                .and_then(|v| v.trim().parse::<i32>().ok())
        });
        let mut api_hash = cli
            .api_hash
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                std::env::var("TELEGRAM_API_HASH")
                    .ok()
                    .map(|v| v.trim().to_string())
                    .filter(|v| !v.is_empty())
            });

        if let Some(env_path) = &cli.api_env_file {
            let env_map = parse_env_file(env_path)?;
            if api_id.is_none() {
                if let Some(raw_id) = env_map.get("TELEGRAM_API_ID") {
                    api_id = Some(
                        raw_id
                            .parse::<i32>()
                            .map_err(|_| "invalid TELEGRAM_API_ID in --api-env-file".to_string())?,
                    );
                }
            }
            if api_hash.is_none() {
                if let Some(raw_hash) = env_map.get("TELEGRAM_API_HASH") {
                    if !raw_hash.is_empty() {
                        api_hash = Some(raw_hash.clone());
                    }
                }
            }
        }

        let token = token
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty())
            .ok_or_else(|| {
                "bot token is required (--token, ZGATEWAY_BOT_TOKEN, or --cc-connect-config)"
                    .to_string()
            })?;

        let parsed_bot_id = parse_bot_id_from_token(&token)?;
        let bot_id = match cli.bot_id {
            Some(expected) => {
                if expected != parsed_bot_id {
                    return Err(format!(
                        "--bot-id ({expected}) does not match token prefix ({parsed_bot_id})"
                    ));
                }
                expected
            }
            None => parsed_bot_id,
        };

        let allow_from = allow_from.ok_or_else(|| {
            "allowlist is required (--allow-from, ZGATEWAY_ALLOW_FROM, or --cc-connect-config)"
                .to_string()
        })?;
        if allow_from.is_empty() {
            return Err("allow_from must contain at least one user ID".to_string());
        }

        let api_id = api_id.filter(|&id| id > 0).ok_or_else(|| {
            "Telegram API ID is required (--api-id, ZGATEWAY_API_ID, TELEGRAM_API_ID, or --api-env-file)"
                .to_string()
        })?;
        let api_hash = api_hash.filter(|h| !h.is_empty()).ok_or_else(|| {
            "Telegram API hash is required (--api-hash, ZGATEWAY_API_HASH, TELEGRAM_API_HASH, or --api-env-file)"
                .to_string()
        })?;

        let identity = cli
            .identity
            .map(|s| s.trim().trim_start_matches('@').to_string())
            .filter(|s| !s.is_empty());

        let check_menu = cli.check_menu_user.map(|user_id| CheckMenuConfig {
            user_id,
            expected_text: cli.check_menu_text.filter(|s| !s.is_empty()),
            expected_url: cli.check_menu_url.filter(|s| !s.is_empty()),
        });

        let cloud_base_url = cli.cloud_base_url.trim_end_matches('/').to_string();

        Ok(Config {
            socket: cli.socket,
            state_dir: cli.state_dir,
            token,
            bot_id,
            identity,
            allow_from,
            api_id,
            api_hash,
            check_menu,
            cloud_base_url,
        })
    }

    pub fn cursor_db_path(&self) -> PathBuf {
        self.state_dir.join("cursor.sqlite")
    }

    pub fn session_path(&self) -> PathBuf {
        self.state_dir.join("bot.grammers.session")
    }

    pub fn lock_path(&self) -> PathBuf {
        self.state_dir.join("lock")
    }

    pub fn cloud_bot_url(&self, method: &str) -> String {
        format!("{}/bot{}/{}", self.cloud_base_url, self.token, method)
    }
}

pub fn parse_bot_id_from_token(token: &str) -> Result<i64, String> {
    let (prefix, secret) = token
        .split_once(':')
        .ok_or_else(|| "bot token must have '<bot_id>:<secret>' format".to_string())?;
    if secret.trim().is_empty() {
        return Err("bot token secret must not be empty".to_string());
    }
    let id = prefix
        .parse::<i64>()
        .map_err(|_| "bot token prefix before ':' must be a numeric bot ID".to_string())?;
    if id <= 0 {
        return Err("bot ID must be positive".to_string());
    }
    Ok(id)
}

pub fn parse_allow_from_csv(csv: &str) -> Result<HashSet<i64>, String> {
    let mut set = HashSet::new();
    for raw in csv.split(',') {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        let id = trimmed
            .parse::<i64>()
            .map_err(|_| format!("invalid user ID in allow_from: '{trimmed}'"))?;
        if id <= 0 {
            return Err(format!("user ID in allow_from must be positive: {id}"));
        }
        set.insert(id);
    }
    if set.is_empty() {
        return Err("allow_from contains no valid user IDs".to_string());
    }
    Ok(set)
}

pub fn parse_env_file(path: &Path) -> Result<HashMap<String, String>, String> {
    let content = fs::read_to_string(path)
        .map_err(|e| format!("failed to read env file '{}': {e}", path.display()))?;
    Ok(parse_env_str(&content))
}

pub fn parse_env_str(content: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for line in content.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let stripped = trimmed
            .strip_prefix("export ")
            .map(str::trim_start)
            .unwrap_or(trimmed);
        let Some((k, v)) = stripped.split_once('=') else {
            continue;
        };
        let key = k.trim();
        if key.is_empty() {
            continue;
        }
        let mut val = v.trim();
        if (val.starts_with('"') && val.ends_with('"') && val.len() >= 2)
            || (val.starts_with('\'') && val.ends_with('\'') && val.len() >= 2)
        {
            val = &val[1..val.len() - 1];
        }
        map.insert(key.to_string(), val.to_string());
    }
    map
}

pub fn load_cc_connect_project(
    path: &Path,
    project_name: &str,
) -> Result<(String, HashSet<i64>), String> {
    let content = fs::read_to_string(path)
        .map_err(|e| format!("failed to read config '{}': {e}", path.display()))?;
    parse_cc_connect_toml(&content, project_name)
}

pub fn parse_cc_connect_toml(
    content: &str,
    project_name: &str,
) -> Result<(String, HashSet<i64>), String> {
    let doc: toml::Value =
        toml::from_str(content).map_err(|e| format!("failed to parse TOML config: {e}"))?;
    let projects = doc
        .get("projects")
        .and_then(|v| v.as_array())
        .ok_or_else(|| "missing [[projects]] array in config".to_string())?;

    let matching: Vec<&toml::Value> = projects
        .iter()
        .filter(|p| p.get("name").and_then(|v| v.as_str()) == Some(project_name))
        .collect();
    if matching.len() != 1 {
        return Err(format!(
            "expected exactly 1 project named '{project_name}', found {}",
            matching.len()
        ));
    }
    let project = matching[0];
    let platforms = project
        .get("platforms")
        .and_then(|v| v.as_array())
        .ok_or_else(|| format!("project '{project_name}' has no platforms"))?;

    let platform = if platforms.len() == 1 {
        &platforms[0]
    } else {
        platforms
            .iter()
            .find(|p| p.get("type").and_then(|v| v.as_str()) == Some("telegram"))
            .ok_or_else(|| {
                format!("project '{project_name}' has multiple platforms and none with type='telegram'")
            })?
    };

    let options = platform
        .get("options")
        .and_then(|v| v.as_table())
        .ok_or_else(|| format!("project '{project_name}' platform missing options table"))?;

    let token = options
        .get("token")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| format!("project '{project_name}' missing options.token"))?
        .to_string();

    let allow_val = options
        .get("allow_from")
        .ok_or_else(|| format!("project '{project_name}' missing options.allow_from"))?;

    let allow_from = match allow_val {
        toml::Value::String(s) => parse_allow_from_csv(s)?,
        toml::Value::Array(items) => {
            let mut set = HashSet::new();
            for item in items {
                let id = match item {
                    toml::Value::Integer(n) => *n,
                    toml::Value::String(s) => s
                        .trim()
                        .parse::<i64>()
                        .map_err(|_| format!("invalid allow_from entry '{s}'"))?,
                    _ => return Err("unsupported entry type in allow_from array".to_string()),
                };
                if id <= 0 {
                    return Err(format!("user ID in allow_from must be positive: {id}"));
                }
                set.insert(id);
            }
            if set.is_empty() {
                return Err("allow_from array is empty".to_string());
            }
            set
        }
        _ => return Err("options.allow_from must be a string or array".to_string()),
    };

    Ok((token, allow_from))
}
