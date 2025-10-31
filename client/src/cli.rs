use std::fs;
use std::path::PathBuf;
use clap::{Parser, Subcommand};

/// Main CLI structure
#[derive(Debug, Clone, Parser)]
#[command(name = "korg-client")]
#[command(about = "A ngrok like tool")]
pub struct Cli {
    #[command(subcommand)]
    pub command: Commands,
}

/// Available commands
#[derive(Debug, Clone, Subcommand)]
pub enum Commands {
    /// Start tunneling to expose local service
    Tunnel(ClientCliConfig),
}

/// CLI configuration for tunneling
#[derive(Debug, Clone, Parser, PartialEq)]
pub struct ClientCliConfig {
    /// Local address to tunnel (e.g., http://localhost:3000)
    #[clap(long, short = 'l')]
    pub localhost_address: String,

    /// API key for authentication
    #[clap(long, short = 'k')]
    pub api_key: Option<String>,
}

impl ClientCliConfig {
    /// Load api-key based on CLI configuration
    pub fn save_api_key(api_key: &str) -> std::io::Result<()> {
        print!("Saving api-key to OS config");
        let mut config_path = dirs::config_dir().unwrap_or_else(|| PathBuf::from("."));
        config_path.push("korg/config.toml");

        // Ensure the directory exists
        fs::create_dir_all(config_path.parent().unwrap())?;

        // Save the API key
        fs::write(&config_path, format!("api_key = \"{}\"\n", api_key))?;
        Ok(())
    }

    pub fn load_api_key() -> Option<String> {
        println!("Reading api-key from OS config");
        let mut config_path = dirs::config_dir()?;
        config_path.push("korg/config.toml");

        let contents = std::fs::read_to_string(config_path).ok()?;
        for line in contents.lines() {
            if let Some(key) = line.strip_prefix("api_key = ") {
                return Some(key.trim_matches('"').to_string());
            }
        }
        None
    }
}
