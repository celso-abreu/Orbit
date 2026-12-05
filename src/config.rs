use std::path::PathBuf;

#[derive(Debug, Clone)]
pub struct Config {
    pub database_url: String,
    pub storage_path: PathBuf,
    pub api_secret: String,
    pub port: u16,
}

impl Config {
    pub fn from_env() -> anyhow::Result<Self> {
        // dotenvy já carregado em main antes de chamar
        let database_url = std::env::var("DATABASE_URL")
            .unwrap_or_else(|_| "sqlite://./data/orbit.db?mode=rwc".to_string());
        let storage_path = std::env::var("STORAGE_PATH")
            .unwrap_or_else(|_| "./data/storage".to_string());
        let api_secret = std::env::var("API_SECRET")
            .map_err(|_| anyhow::anyhow!("API_SECRET não definido — configure .env ou variável de ambiente"))?;
        if api_secret.trim().is_empty() {
            anyhow::bail!("API_SECRET não pode ser vazio");
        }
        let port: u16 = std::env::var("PORT")
            .ok()
            .and_then(|p| p.parse().ok())
            .unwrap_or(3000);

        Ok(Self {
            database_url,
            storage_path: PathBuf::from(storage_path),
            api_secret,
            port,
        })
    }
}
