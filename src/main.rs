mod auth;
mod config;
mod db;
mod handlers;
mod media;
mod models;
mod storage;

use axum::{
    routing::{delete, get, post},
    Router,
};
use std::net::SocketAddr;
use tower_http::trace::TraceLayer;
use tracing_subscriber::EnvFilter;

use config::Config;
use handlers::{create_folder, delete_file, download_file, get_thumb, health, list_files, list_photos, upload_file};

#[derive(Debug, Clone)]
pub struct AppState {
    pub pool: sqlx::SqlitePool,
    pub storage_path: std::path::PathBuf,
    pub api_secret: String,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cfg = Config::from_env()?;
    tracing::info!("config: storage_path={} port={}", cfg.storage_path.display(), cfg.port);

    // Garante diretório pai do arquivo SQLite (ex: ./data para ./data/orbit.db)
    if let Some(db_file) = cfg
        .database_url
        .strip_prefix("sqlite://")
        .or_else(|| cfg.database_url.strip_prefix("sqlite:"))
    {
        let path_part = db_file.split('?').next().unwrap_or(db_file);
        if let Some(parent) = std::path::Path::new(path_part).parent() {
            if !parent.as_os_str().is_empty() {
                tokio::fs::create_dir_all(parent).await?;
                tracing::info!("db parent dir ensured at {}", parent.display());
            }
        }
    }

    // Inicializa DB com WAL, busy_timeout, FK, migrations
    let pool = db::init_pool(&cfg.database_url).await?;

    // Garante diretórios CAS
    storage::ensure_dirs(&cfg.storage_path).await?;
    tracing::info!("storage dirs ensured at {}", cfg.storage_path.display());

    // Limpeza opcional de tmp órfãos com mtime >24h (best-effort)
    {
        let tmp_dir = cfg.storage_path.join("tmp");
        tokio::spawn(async move {
            if let Ok(mut rd) = tokio::fs::read_dir(&tmp_dir).await {
                while let Ok(Some(entry)) = rd.next_entry().await {
                    if let Ok(meta) = entry.metadata().await {
                        if let Ok(modified) = meta.modified() {
                            if let Ok(elapsed) = modified.elapsed() {
                                if elapsed.as_secs() > 24 * 3600 {
                                    let p = entry.path();
                                    let _ = tokio::fs::remove_file(&p).await;
                                    tracing::info!("tmp órfão removido {}", p.display());
                                }
                            }
                        }
                    }
                }
            }
        });
    }

    let state = AppState {
        pool: pool.clone(),
        storage_path: cfg.storage_path.clone(),
        api_secret: cfg.api_secret.clone(),
    };

    // Rotas públicas (sem auth)
    let public = Router::new().route("/health", get(health));

    // Rotas protegidas (com auth + multipart streaming)
    // Nota: DefaultBodyLimit::disable() apenas no upload, conforme planejamento §3.2
    let protected = Router::new()
        .route("/folders", post(create_folder))
        .route("/files", get(list_files))
        .route(
            "/files/upload",
            post(upload_file).layer(axum::extract::DefaultBodyLimit::disable()),
        )
        .route("/files/:id/download", get(download_file))
        .route("/files/:id", delete(delete_file))
        .route("/photos", get(list_photos))
        .route("/photos/:id/thumb", get(get_thumb))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            auth::require_auth,
        ));

    let app = Router::new()
        .merge(public)
        .merge(protected)
        .layer(TraceLayer::new_for_http())
        .with_state(state);

    let addr = SocketAddr::from(([0, 0, 0, 0], cfg.port));
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!("Orbit server listening on {}", listener.local_addr()?);

    axum::serve(listener, app).await?;

    Ok(())
}
