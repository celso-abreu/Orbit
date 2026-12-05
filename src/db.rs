use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::SqlitePool;
use std::str::FromStr;
use std::time::Duration;

pub async fn init_pool(database_url: &str) -> anyhow::Result<SqlitePool> {
    // Usa SqliteConnectOptions para garantir PRAGMAs por conexão (WAL, busy_timeout, FK, etc.)
    // Isso é mais robusto que executar PRAGMA apenas em uma conexão do pool.
    let mut opts = SqliteConnectOptions::from_str(database_url)?
        .create_if_missing(true)
        .journal_mode(SqliteJournalMode::Wal)
        .synchronous(SqliteSynchronous::Normal)
        .busy_timeout(Duration::from_millis(5000))
        .foreign_keys(true);

    // Garante que URL com query ?mode=rwc seja respeitada; SqliteConnectOptions já lida
    // Mas se DATABASE_URL for apenas caminho, convertemos.
    // O método from_str já trata sqlite:// prefix.

    let pool = SqlitePoolOptions::new()
        .max_connections(5)
        .acquire_timeout(Duration::from_secs(5))
        .connect_with(opts)
        .await?;

    // Reforça PRAGMAs no nível do pool (idempotente) caso alguma conexão tenha sido criada antes
    // e garante que migrations vejam WAL já ativo.
    // Essas queries são executadas em uma conexão do pool e persistem para o arquivo DB.
    sqlx::query("PRAGMA journal_mode=WAL;")
        .execute(&pool)
        .await?;
    sqlx::query("PRAGMA foreign_keys=ON;")
        .execute(&pool)
        .await?;
    sqlx::query("PRAGMA busy_timeout=5000;")
        .execute(&pool)
        .await?;
    sqlx::query("PRAGMA synchronous=NORMAL;")
        .execute(&pool)
        .await?;

    // Migrations automáticas
    sqlx::migrate!("./migrations").run(&pool).await?;

    tracing::info!("SQLite pool inicializado (WAL, busy_timeout=5000, FK=ON, sync=NORMAL)");

    Ok(pool)
}
