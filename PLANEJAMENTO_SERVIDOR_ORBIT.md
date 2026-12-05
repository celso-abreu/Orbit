# Orbit — Planejamento do Servidor Self-Hosted (Drive + Fotos)

> **Status:** 🔍 REVISADO — correções §2.1–2.3 aplicadas, pronto para Fase 0  
> **Stack:** Rust 2021 · Tokio · Axum · SQLite (sqlx) · SHA-256 streaming · image + kamadak-exif  
> **Branch:** `arena/8e457bb6-orbit` — base `61a4e5e`  
> **Data:** 2026-12-05 (revisão 2026-12-05)

> **Changelog da Revisão Técnica (pré-implementação):**
> - **§2.1 Upload:** ordem corrigida — hash só após EOF, verificação `blobs/<sha>` depois, `rename` com tratamento de corrida `AlreadyExists` → dedup.
> - **§2.2 Deleção:** removido `LEFT JOIN` + `DELETE media_metadata` explícito; `ON DELETE CASCADE` já cobre, fluxo agora `SELECT sha` → `DELETE files` → `COUNT` → `COMMIT` → GC pós-commit.
> - **§2.3 sqlx:** features reduzidas para `["runtime-tokio","sqlite","migrate"]` (sem `uuid`/`chrono`); ids e timestamps seguem como `TEXT` (`String`/`RFC3339`).
> - Planejamento mantido para implementação Fase 0→5 conforme abaixo.

---

## 1. Sumário Executivo

O **Orbit Server** é o backend self-hosted que unifica dois domínios hoje separados em soluções proprietárias:

| Domínio | Análogo | Entidade principal |
|---------|---------|-------------------|
| **Drive** | Google Drive / Nextcloud | `folders` + `files` (qualquer `mime_type`) |
| **Fotos** | Google Fotos / Immich | `files.is_media = 1` + `media_metadata` + thumbnails |

O cliente (web/mobile) será desenvolvido depois. Portanto o servidor deve entregar **API REST completa, idempotente onde couber, segura contra concorrência e com contrato estável** (JSON + streaming binário).

Princípios de projeto:

1. **Zero-bloat em memória:** uploads/downloads sempre em streaming, nunca `Vec<u8>` com arquivo inteiro.
2. **Deduplicação por conteúdo (CAS):** mesmo `sha256` → um único blob em disco.
3. **Correção concorrente:** transações SQLite + WAL + `busy_timeout` + operações de FS atômicas (`rename`/`unlink` pós-commit).
4. **Falha isolada de mídia:** thumbnail/EXIF nunca abortam upload principal.
5. **Pronto para cliente futuro:** paginação, ordenação determinística, semântica REST previsível, Bearer auth simples e extensível para JWT/OAuth depois.

---

## 2. Stack Técnica Detalhada

| Camada | Crate / Ferramenta | Versão alvo | Por quê |
|--------|-------------------|-------------|---------|
| Linguagem | `rust` edition 2021 | `>=1.77` | Estabilidade + async maduro |
| Runtime | `tokio` (full) | `1.x` | `fs`, `io`, `spawn_blocking` |
| HTTP | `axum` + `tower`, `tower-http` (TraceLayer, Cors) | `0.7` | Ergonomia + extração tipada + middleware |
| DB | `sqlx` (sqlite, runtime-tokio) | `0.7` | Migrations, pool, query offline opcional |
| Hash | `sha2` `0.10` | streaming | `Sha256::update` por chunk |
| UUID | `uuid` (v4, serde) | `1.x` | `TEXT PK` como string |
| Imagem | `image` `0.25` | thumbnails | decodifica JPEG/PNG/WebP/etc, resize |
| EXIF | `kamadak-exif` `0.5` | metadados | `DateTimeOriginal`, `Model`, dimensões |
| Multipart | `axum::extract::Multipart` | nativo | streaming de campos |
| Streaming DL | `tokio-util` `io::ReaderStream` + `axum::body::Body::from_stream` | `0.7` | zero-copy streaming |
| Serialização | `serde` / `serde_json` | `1.x` | |
| Config | `dotenvy` | `0.15` | `.env` → `std::env` |
| Logs | `tracing` + `tracing-subscriber` (fmt + EnvFilter) | `0.1` | `RUST_LOG` |
| Data/hora | `chrono` (opcional) ou `time` | — | `RFC3339` em `created_at`/`taken_at` |

### `Cargo.toml` previsto (resumo de dependências) — **REVISADO §2.3**

```toml
[package]
name = "orbit-server"
version = "0.1.0"
edition = "2021"

[dependencies]
axum = { version = "0.7", features = ["multipart"] }
tokio = { version = "1", features = ["full"] }
tokio-util = { version = "0.7", features = ["io"] }
tower = "0.4"
tower-http = { version = "0.6", features = ["trace", "cors"] }
sqlx = { version = "0.7", features = ["runtime-tokio", "sqlite", "migrate"] }
sha2 = "0.10"
uuid = { version = "1", features = ["v4", "serde"] }
image = "0.25"
kamadak-exif = "0.5"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
tracing = "0.1"
tracing-subscriber = { version = "0.3", features = ["env-filter"] }
dotenvy = "0.15"
```

> **Correção §2.3:** `sqlx` **sem** `uuid`/`chrono` — `id` e timestamps são `TEXT` (`String`/`RFC3339`), evitando complexidade e build mais lento. `uuid` crate segue como dependência direta para `Uuid::new_v4()`. `chrono` removido (usar `time` ou `chrono` apenas se necessário, mas não via `sqlx`). Feature `migrate` mantida para `sqlx::migrate!`.


---

## 3. Arquitetura e Regras de Concorrência

### 3.1 Estrutura de Diretórios em Disco (CAS)

```
<STORAGE_PATH>/
├── blobs/        # <sha256>  (arquivo binário imutável, content-addressable)
├── thumbs/       # <sha256>.jpg  (thumbnail JPEG 320px)
└── tmp/          # <uuid>.part  (upload em progresso, limpo em caso de falha)
```

- `STORAGE_PATH` vem de `.env` (`./data/storage` por padrão em dev).
- `blobs/<sha>` é imutável: escrito uma vez, lido N vezes, removido apenas com contagem 0.
- `thumbs/<sha>.jpg` segue o mesmo ciclo de vida do blob (órfão → delete).
- `tmp/` deve ser criado no boot (`tokio::fs::create_dir_all`) e pode ser limpo periodicamente (arquivos com `mtime > 24h`).

### 3.2 Fluxo de Upload (POST /files/upload) — Streaming + Dedup — **REVISADO §2.1**

```
Client multipart ──► Axum Multipart ──► tmp/<uuid>.part  (tokio::io::AsyncWriteExt)
                         │                     │
                         │  chunk ──► Sha256::update(chunk)  [hash só existe após EOF]
                         │                     │
                         └─► ao EOF: hasher.finalize() → hex <sha256_hex> + size_bytes
                                                       │
                              ┌────────────────────────┤
                              │ existe blobs/<sha>?    │  [verificação APÓS hash completo]
                        ┌─────┴─────┐                  │
                        │  SIM      │  NÃO             │
                        │  unlink   │  rename tmp→blobs/<sha> (atômico no mesmo FS)
                        │  tmp      │  └─► se rename falha com AlreadyExists (corrida),
                        │           │       remover tmp e seguir como dedup
                        └─────┬─────┘                  │
                              └──────────┬─────────────┘
                                         ▼
                              INSERT files (id, name, folder_id, size, sha, mime, is_media)
                                         │
                              se is_media (mime starts_with "image/"):
                                         │
                              spawn_blocking ──► image::open(blobs/<sha>)
                                                    ├─► resize 320x320 (thumbnailIn)
                                                    ├─► save thumbs/<sha>.jpg (qual 80)
                                                    └─► kamadak-exif::Reader::new().read_from_container(...)
                                                        └─► extrai taken_at, width, height, camera_model
                                                            └─► INSERT media_metadata (ON CONFLICT warn)
                              (qualquer erro aqui = tracing::warn!, NÃO rollback do file)
```

**Ordem real corrigida (§2.1):**

1. Abrir `<STORAGE_PATH>/tmp/<uuid>.part` e gravar chunks com `tokio::io::AsyncWriteExt` enquanto alimenta `Sha256::update`.
2. Ao atingir EOF, finalizar hash (`sha256_hex = hex::encode(hasher.finalize())`) e registrar `size_bytes`.
3. Verificar `<STORAGE_PATH>/blobs/<sha256_hex>`:
   - Se **não** existir: `tokio::fs::rename(tmp_path, blob_path)`. Se retornar erro `AlreadyExists` (corrida com outro upload idêntico), remover `tmp_path` (`remove_file`) e seguir como deduplicado.
   - Se **já** existir: remover `tmp_path` (`tokio::fs::remove_file`) e reutilizar blob existente.

**Pontos críticos (inalterados + reforço):**

- `DefaultBodyLimit::disable()` **apenas** na rota `/files/upload`; demais rotas mantêm limite padrão (ou `2 MB` para JSON).
- `tokio::fs::File::create(tmp)` + loop `field.chunk().await?` → `file.write_all(&chunk).await?` + `hasher.update(&chunk)`.
- Tamanho limitado por validação pós-stream (ou `Content-Length` se presente) — ex.: `MAX_FILE_SIZE = 500 MB` via env.
- Promoção usa `tokio::fs::rename` quando `blobs/<sha>` não existe; se falhar com `AlreadyExists` (corrida), tratar como dedup (remover tmp).
- Concorrência de dedup: dois uploads idênticos simultâneos → ambos escrevem `tmp` distintos, um `rename` vence, outro detecta `blobs/<sha>` já existe no segundo `try_exists`/erro de rename e limpa tmp. Nenhum dado é perdido.

### 3.3 Fluxo de Deleção Segura (DELETE /files/:id) — **REVISADO §2.2**

```
BEGIN IMMEDIATE TRANSACTION
  SELECT sha256_hash FROM files WHERE id = :id  -- 404 se não existir

  DELETE FROM files WHERE id = :id
    -- media_metadata removida automaticamente via ON DELETE CASCADE (sem DELETE explícito)

  SELECT COUNT(*) FROM files WHERE sha256_hash = :sha
COMMIT  -- ou ROLLBACK em erro

-- Pós-COMMIT, fora da transação (FS não é transacional):
if count == 0 {
   tokio::fs::remove_file(blobs/<sha>).await  // ignorar NotFound
   tokio::fs::remove_file(thumbs/<sha>.jpg).await // ignorar NotFound
}
```

> **Correção §2.2:** removido `LEFT JOIN media_metadata` desnecessário na leitura inicial e `DELETE FROM media_metadata` explícito — o schema já possui `ON DELETE CASCADE` em `media_metadata.file_id`. A transação faz apenas `SELECT sha`, `DELETE files`, `COUNT`.

- `BEGIN IMMEDIATE` garante `RESERVED` lock e evita `SQLITE_BUSY` em concorrência de escrita; `busy_timeout = 5000 ms` dá retry automático.
- Leitura da contagem **dentro** da transação evita corrida: `DELETE + COUNT` é atômico do ponto de vista do DB.
- Remoção física **após** `COMMIT` evita apagar blob ainda referenciado se transação rollbackar.
- Se dois `DELETE` do último referenciador concorrerem, apenas um verá `count == 0` após seu `COMMIT`; o outro verá `count == 1` antes de deletar (se serializado antes) ou `0` depois — somente o que fez `COMMIT` por último removerá o arquivo; o primeiro `remove_file` já terá removido, o segundo receberá `NotFound` (tratado como `Ok`).

### 3.4 Configuração SQLite Concorrente

```rust
// db.rs — pool
let pool = SqlitePoolOptions::new()
    .max_connections(5)
    .acquire_timeout(Duration::from_secs(5))
    .connect(&database_url).await?;

sqlx::query("PRAGMA journal_mode=WAL;").execute(&pool).await?;
sqlx::query("PRAGMA foreign_keys=ON;").execute(&pool).await?;
sqlx::query("PRAGMA busy_timeout=5000;").execute(&pool).await?;
sqlx::query("PRAGMA synchronous=NORMAL;").execute(&pool).await?;

// migrations automáticas
sqlx::migrate!("./migrations").run(&pool).await?;
```

---

## 4. Modelo de Dados (SQLite)

### 4.1 `migrations/001_init.sql` (proposto)

```sql
-- Orbit — schema inicial (Drive + Fotos)

PRAGMA foreign_keys=ON;

CREATE TABLE IF NOT EXISTS folders (
    id          TEXT PRIMARY KEY NOT NULL,
    name        TEXT NOT NULL,
    parent_id   TEXT NULL REFERENCES folders(id) ON DELETE SET NULL,
    created_at  TEXT NOT NULL
    -- CHECK(length(name) > 0) pode ser adicionado
);

CREATE INDEX IF NOT EXISTS idx_folders_parent_id ON folders(parent_id);

CREATE TABLE IF NOT EXISTS files (
    id          TEXT PRIMARY KEY NOT NULL,
    name        TEXT NOT NULL,
    folder_id   TEXT NULL REFERENCES folders(id) ON DELETE SET NULL,
    size_bytes  INTEGER NOT NULL CHECK(size_bytes >= 0),
    sha256_hash TEXT NOT NULL,
    mime_type   TEXT NOT NULL,
    is_media    INTEGER NOT NULL DEFAULT 0 CHECK(is_media IN (0,1)),
    created_at  TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_files_folder_id  ON files(folder_id);
CREATE INDEX IF NOT EXISTS idx_files_sha256     ON files(sha256_hash);
CREATE INDEX IF NOT EXISTS idx_files_is_media   ON files(is_media);
CREATE INDEX IF NOT EXISTS idx_files_created_at ON files(created_at);

CREATE TABLE IF NOT EXISTS media_metadata (
    file_id      TEXT PRIMARY KEY NOT NULL REFERENCES files(id) ON DELETE CASCADE,
    taken_at     TEXT NULL,
    width        INTEGER NULL CHECK(width  IS NULL OR width  > 0),
    height       INTEGER NULL CHECK(height IS NULL OR height > 0),
    camera_model TEXT NULL,
    thumb_path   TEXT NULL
);

CREATE INDEX IF NOT EXISTS idx_media_taken_at ON media_metadata(taken_at);
```

**Notas:**

- `TEXT` para `id` (UUID v4 string) → legível, sem BLOB.
- `created_at` / `taken_at` em `RFC3339` (`chrono::Utc::now().to_rfc3339()`), ordenável lexicamente.
- `parent_id` e `folder_id` `SET NULL` ao deletar pai → arquivos órfãos vão para raiz; alternativa seria `RESTRICT` (impedir delete de pasta não vazia) — **decisão de produto a confirmar** (documentado como TODO).
- Futuro `002_*` pode adicionar `UNIQUE(name, parent_id)` para pastas e `UNIQUE(name, folder_id)` para arquivos se desejado.

### 4.2 Structs Rust (`models.rs`)

```rust
// Reuso entre DB e JSON
#[derive(Debug, Serialize, Deserialize, sqlx::FromRow)]
pub struct Folder {
    pub id: String,
    pub name: String,
    pub parent_id: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Serialize, Deserialize, sqlx::FromRow)]
pub struct File {
    pub id: String,
    pub name: String,
    pub folder_id: Option<String>,
    pub size_bytes: i64,
    pub sha256_hash: String,
    pub mime_type: String,
    pub is_media: i64, // 0/1, ou bool com sqlx
    pub created_at: String,
}

#[derive(Debug, Serialize, Deserialize, sqlx::FromRow)]
pub struct MediaMetadata {
    pub file_id: String,
    pub taken_at: Option<String>,
    pub width: Option<i64>,
    pub height: Option<i64>,
    pub camera_model: Option<String>,
    pub thumb_path: Option<String>,
}

// DTOs de API
pub struct CreateFolderRequest { pub name: String, pub parent_id: Option<String> }
pub struct ListFilesQuery { pub folder_id: Option<String>, pub limit: Option<i64>, pub offset: Option<i64> }
pub struct ListPhotosQuery { pub limit: Option<i64>, pub offset: Option<i64> }
```

---

## 5. Endpoints REST Essenciais

| # | Método | Rota | Auth | Descrição | Status |
|---|--------|------|------|-----------|--------|
| 1 | `GET` | `/health` | ❌ | `{"status":"ok","storage":"ok","db":"ok"}` + checa `STORAGE_PATH` acessível e `SELECT 1` | 200 |
| 2 | `POST` | `/folders` | ✅ | Body `{"name","parent_id?"}` → `201 {folder}` | 201/400/401/404 |
| 3 | `POST` | `/files/upload` | ✅ | `multipart: file=@..., folder_id?` → `201 {file, media_metadata?}` | 201/400/401 |
| 4 | `GET` | `/files` | ✅ | `?folder_id=&limit=50&offset=0` → `{folders:[], files:[]}` | 200 |
| 5 | `GET` | `/files/:id/download` | ✅ | Stream `200` com `Content-Type`, `Content-Length`, `Content-Disposition: attachment; filename="..."` | 200/404 |
| 6 | `DELETE` | `/files/:id` | ✅ | Remove registro + GC de blob/thumb se órfão → `204` | 204/404 |
| 7 | `GET` | `/photos` | ✅ | `?limit=&offset=` → `files` com `is_media=1` ordenados `taken_at DESC, created_at DESC` | 200 |
| 8 | `GET` | `/photos/:id/thumb` | ✅ | Stream `thumbs/<sha>.jpg` ou fallback `blobs/<sha>` com `Content-Type` apropriado | 200/404 |

### 5.1 Detalhes por Endpoint

#### `GET /health`
- Sem auth.
- Checa `tokio::fs::metadata(STORAGE_PATH).await.is_ok()` e `sqlx::query("SELECT 1").execute(pool)`.
- Retorna `200 {"status":"ok","storage":"ok","db":"ok"}` ou `503 {"status":"degraded",...}`.

#### `POST /folders`
- Valida `name` não vazio, `parent_id` existe se fornecido.
- Gera `id = Uuid::new_v4().to_string()`, `created_at = Utc::now().to_rfc3339()`.
- `INSERT INTO folders ...` → retorna `201`.

#### `POST /files/upload`
- `DefaultBodyLimit::disable()` no router dessa rota.
- Itera `Multipart`: extrai `folder_id` (campo texto) e `file` (campo binário com `file_name`).
- Valida `mime_type` via `field.content_type()` ou sniff (`mime_guess` opcional, mas não obrigatório; fallback `application/octet-stream`).
- Streaming para `tmp/<uuid>.part` + `Sha256`.
- Promoção/dedup conforme §3.2.
- `is_media = mime.starts_with("image/")` (poderia incluir `video/*` no futuro).
- `INSERT files`.
- Se `is_media`: `spawn_blocking` para thumbnail/EXIF (ver §6.2).

#### `GET /files`
- `folder_id` ausente → raiz (`WHERE folder_id IS NULL`).
- `limit` default `50`, max `100`; `offset` default `0`.
- Retorna `{"folders": Folder[], "files": File[]}` — pastas primeiro (ordem `created_at ASC`), arquivos `created_at DESC`.

#### `GET /files/:id/download`
- `SELECT sha256_hash, name, mime_type, size_bytes FROM files WHERE id=?`.
- `tokio::fs::File::open(blobs/<sha>)` → `ReaderStream::new(file)` → `Body::from_stream`.
- Headers: `Content-Type: <mime>`, `Content-Length: <size>`, `Content-Disposition: attachment; filename="<name>"`.

#### `DELETE /files/:id`
- Fluxo §3.3; retorna `204` mesmo se blob já removido; `404` se `id` não existe.

#### `GET /photos`
- `SELECT files.* LEFT JOIN media_metadata ... WHERE is_media=1 ORDER BY taken_at DESC NULLS LAST, created_at DESC LIMIT ? OFFSET ?`.
- Paginação idêntica a `/files`.

#### `GET /photos/:id/thumb`
- `SELECT sha256_hash, thumb_path FROM files JOIN media_metadata ... WHERE id=? AND is_media=1`.
- Tenta `tokio::fs::File::open(thumb_path ou thumbs/<sha>.jpg)`.
- Se `NotFound` → fallback para `blobs/<sha>` (serve original).
- `Content-Type: image/jpeg` para thumb, ou `mime_type` original no fallback.

---

## 6. Módulos (`src/`)

```
src/
├── main.rs      # bootstrap: dotenvy, tracing, config, db pool, storage dirs, router, listener
├── config.rs    # struct Config { database_url, storage_path, api_secret, port } + from_env()
├── db.rs        # init_pool(), migrate(), pragmas
├── models.rs    # structs Folder/File/MediaMetadata + DTOs
├── storage.rs   # CAS helpers: tmp_path(), blob_path(), thumb_path(), save_stream(), promote(), gc_if_orphan()
├── media.rs     # generate_thumbnail() + extract_exif() (blocking)
├── handlers.rs  # cada endpoint como async fn + helpers de paginação/validação
└── auth.rs      # Bearer extractor / middleware
```

### 6.1 `config.rs`
- Lê `DATABASE_URL` (default `sqlite://./data/orbit.db?mode=rwc`), `STORAGE_PATH` (`./data/storage`), `API_SECRET` (obrigatório, senão panic no boot), `PORT` (`3000`), `RUST_LOG` (`info`).
- Cria `data/` e `data/storage/{blobs,thumbs,tmp}` se não existirem.

### 6.2 `media.rs` — executado em `spawn_blocking`

```rust
pub fn generate_thumbnail(blob_path: &Path, thumb_path: &Path) -> anyhow::Result<(u32,u32)> {
    let img = image::open(blob_path)?;
    let thumb = img.thumbnail(320, 320); // preserva aspecto
    thumb.save_with_format(thumb_path, image::ImageFormat::Jpeg)?;
    Ok((thumb.width(), thumb.height()))
}

pub fn extract_exif(blob_path: &Path) -> Option<ExifData> {
    let file = std::fs::File::open(blob_path).ok()?;
    let mut buf = std::io::BufReader::new(&file);
    let exif = exif::Reader::new().read_from_container(&mut buf).ok()?;
    // taken_at ← DateTimeOriginal | DateTime
    // camera_model ← Model
    // width/height ← PixelXDimension / PixelYDimension ou dimensões da imagem
    ...
}
```

- Em `handlers::upload`, capturar `blob_path` e `thumb_path` owned (`PathBuf`) e mover para `spawn_blocking`.
- Erros → `tracing::warn!("thumbnail failed for {}: {}", sha, e)`; não propagar.

### 6.3 `auth.rs`

```rust
pub struct AuthenticatedUser; // marker

#[async_trait]
impl<S> FromRequestParts<S> for AuthenticatedUser where S: Send+Sync {
    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, Response> {
        let secret = env::var("API_SECRET").unwrap();
        let auth = parts.headers.get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if auth == format!("Bearer {}", secret) { Ok(Self) }
        else { Err((StatusCode::UNAUTHORIZED, Json(json!({"error":"unauthorized"}))).into_response()) }
    }
}
```

- Aplicado como `Extension` ou `middleware::from_fn` no router autenticado; `/health` fica fora.
- Alternativa: `axum::middleware::from_fn(auth_middleware)` que checa `request.uri().path() == "/health"`.

### 6.4 `storage.rs` — helpers puros de FS

- `fn blob_path(storage: &Path, sha: &str) -> PathBuf`
- `fn thumb_path(storage: &Path, sha: &str) -> PathBuf`
- `fn tmp_path(storage: &Path) -> PathBuf` (gera `tmp/<uuid>.part`)
- `async fn ensure_dirs(storage: &Path) -> io::Result<()>`

### 6.5 `handlers.rs` — assinaturas

```rust
pub async fn health(State(app): State<AppState>) -> impl IntoResponse
pub async fn create_folder(State(app): State<AppState>, _auth: AuthenticatedUser, Json(body): Json<CreateFolderRequest>) -> impl IntoResponse
pub async fn upload_file(State(app): State<AppState>, _auth: AuthenticatedUser, mut multipart: Multipart) -> impl IntoResponse
pub async fn list_files(State(app): State<AppState>, _auth: AuthenticatedUser, Query(q): Query<ListFilesQuery>) -> impl IntoResponse
pub async fn download_file(State(app): State<AppState>, _auth: AuthenticatedUser, Path(id): Path<String>) -> impl IntoResponse
pub async fn delete_file(State(app): State<AppState>, _auth: AuthenticatedUser, Path(id): Path<String>) -> impl IntoResponse
pub async fn list_photos(State(app): State<AppState>, _auth: AuthenticatedUser, Query(q): Query<ListPhotosQuery>) -> impl IntoResponse
pub async fn get_thumb(State(app): State<AppState>, _auth: AuthenticatedUser, Path(id): Path<String>) -> impl IntoResponse
```

### 6.6 `main.rs` — wiring

```rust
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt().with_env_filter(EnvFilter::from_default_env()).init();
    let cfg = Config::from_env()?;
    let pool = db::init_pool(&cfg.database_url).await?;
    storage::ensure_dirs(&cfg.storage_path).await?;
    let state = AppState { pool, storage_path: cfg.storage_path.clone(), api_secret: cfg.api_secret.clone() };

    let public = Router::new().route("/health", get(handlers::health));
    let protected = Router::new()
        .route("/folders", post(handlers::create_folder))
        .route("/files", get(handlers::list_files))
        .route("/files/upload", post(handlers::upload_file).layer(DefaultBodyLimit::disable()))
        .route("/files/:id/download", get(handlers::download_file))
        .route("/files/:id", delete(handlers::delete_file))
        .route("/photos", get(handlers::list_photos))
        .route("/photos/:id/thumb", get(handlers::get_thumb))
        .layer(middleware::from_fn_with_state(state.clone(), auth::require_auth));

    let app = Router::new().merge(public).merge(protected)
        .layer(TraceLayer::new_for_http())
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(format!("0.0.0.0:{}", cfg.port)).await?;
    tracing::info!("Orbit listening on {}", listener.local_addr()?);
    axum::serve(listener, app).await?;
    Ok(())
}
```

---

## 7. Segurança e Organização

- **Auth:** `Authorization: Bearer <API_SECRET>` — comparação em tempo constante opcional (`subtle` não obrigatório para MVP, mas `==` já mitiga timing simples; documentar rotação via restart).
- **CORS:** desabilitado por padrão (self-hosted); habilitar `CorsLayer::permissive()` apenas se cliente web precisar — documentar.
- **Validação:** `name` trim + não vazio, `parent_id`/`folder_id` UUID válido, `limit`/`offset` clamped, `mime_type` não confiável (usar `content_type` do multipart, fallback `application/octet-stream`).
- **Path traversal:** nunca usar `name` como path de FS; FS sempre por `sha` hex (64 chars `[0-9a-f]`).
- **Logs:** `tracing::info!` para requests, `warn!` para fallback de mídia, `error!` para falhas de DB/FS; nunca logar `API_SECRET`.
- **.env.example:**

```env
DATABASE_URL=sqlite://./data/orbit.db?mode=rwc
STORAGE_PATH=./data/storage
API_SECRET=troque-este-segredo-super-forte
PORT=3000
RUST_LOG=info
```

---

## 8. Fluxos de Exemplo (curl) — já no `README.md` futuro

```bash
# health (sem auth)
curl http://localhost:3000/health

# criar pasta
curl -X POST http://localhost:3000/folders \
  -H "Authorization: Bearer $API_SECRET" \
  -H "Content-Type: application/json" \
  -d '{"name":"Viagem 2024"}'

# criar subpasta
curl -X POST http://localhost:3000/folders \
  -H "Authorization: Bearer $API_SECRET" \
  -H "Content-Type: application/json" \
  -d '{"name":"Praia","parent_id":"<uuid-da-pasta-pai>"}'

# upload (pasta opcional)
curl -X POST http://localhost:3000/files/upload \
  -H "Authorization: Bearer $API_SECRET" \
  -F "file=@/tmp/foto.jpg;type=image/jpeg" \
  -F "folder_id=<uuid>"

# listar raiz
curl "http://localhost:3000/files?limit=20&offset=0" \
  -H "Authorization: Bearer $API_SECRET"

# listar pasta específica
curl "http://localhost:3000/files?folder_id=<uuid>" \
  -H "Authorization: Bearer $API_SECRET"

# download
curl -L "http://localhost:3000/files/<file_id>/download" \
  -H "Authorization: Bearer $API_SECRET" -o saida.bin

# deletar
curl -X DELETE "http://localhost:3000/files/<file_id>" \
  -H "Authorization: Bearer $API_SECRET" -v

# galeria de fotos
curl "http://localhost:3000/photos?limit=20&offset=0" \
  -H "Authorization: Bearer $API_SECRET"

# thumbnail (ou fallback)
curl "http://localhost:3000/photos/<file_id>/thumb" \
  -H "Authorization: Bearer $API_SECRET" -o thumb.jpg
```

---

## 9. Roadmap de Implementação (ordem sugerida)

### Fase 0 — Esqueleto (½ dia)
- [ ] `cargo init`, `Cargo.toml`, `config.rs`, `db.rs`, `models.rs` vazios
- [ ] `main.rs` com `GET /health` funcionando + `tracing` + `dotenvy`
- [ ] `migrations/001_init.sql` + `sqlx migrate run`
- [ ] `STORAGE_PATH` dirs + `.env.example` + `README.md` básico

### Fase 1 — Pastas e Listagem (½ dia)
- [ ] `auth.rs` + middleware
- [ ] `POST /folders` + `GET /files` (lista pastas+arquivos, paginação)
- [ ] Testes manuais `curl`; teste de `folder_id` inexistente → `404` ou `400` (definir)

### Fase 2 — Upload CAS com Streaming (1 dia) ⭐ Núcleo
- [ ] `storage.rs` helpers
- [ ] `POST /files/upload` com streaming + `Sha256` + dedup + `INSERT files`
- [ ] `GET /files/:id/download` com `ReaderStream`
- [ ] Teste com arquivo grande (>100 MB) para validar não OOM
- [ ] Teste de dedup: subir mesmo arquivo 2× → um blob, dois rows

### Fase 3 — Deleção Segura + Concorrência (½ dia)
- [ ] `DELETE /files/:id` transacional + GC pós-commit
- [ ] Teste concorrente: dois `DELETE` simultâneos do último referenciador
- [ ] Teste concorrente: dois uploads idênticos simultâneos

### Fase 4 — Fotos / Mídia (½–1 dia)
- [ ] `media.rs` (`spawn_blocking` thumbnail + EXIF)
- [ ] Integração no `upload` (warn-only)
- [ ] `GET /photos` + `GET /photos/:id/thumb` (fallback)
- [ ] Teste com JPEG com EXIF vs PNG sem EXIF vs PDF (não mídia)

### Fase 5 — Polimento (½ dia)
- [ ] `README.md` completo com `curl`, `cargo run`, `sqlx` instruções, `STORAGE_PATH`
- [ ] Tratamento de erros uniforme (`AppError` → `IntoResponse` com `Json({"error":...})`)
- [ ] Limites: `MAX_FILE_SIZE`, `limit` clamp, `offset` validação
- [ ] `TraceLayer`, `RUST_LOG`, `busy_timeout`, `journal_mode` verificados
- [ ] Limpeza de `tmp/` órfão (opcional cron no boot)

**Estimativa total:** 3–4 dias de trabalho focado.

---

## 10. Critérios de Aceitação (Definition of Done)

- [ ] `cargo build --release` e `cargo test` (se houver testes) passam.
- [ ] `cargo run` sobe em `0.0.0.0:$PORT`, `GET /health` 200 sem auth, demais 401 sem Bearer.
- [ ] Upload 200 MB via `curl -F` não estoura RAM (streaming comprovado).
- [ ] Dois uploads do mesmo arquivo → `blobs/<sha>` único, `SELECT COUNT(*) WHERE sha` = 2.
- [ ] Delete de um dos dois → blob permanece; delete do último → blob e thumb removidos.
- [ ] Thumbnail gerado para `image/jpeg` e servido em `/photos/:id/thumb`; fallback OK quando sem thumb.
- [ ] EXIF `taken_at`/`camera_model` preenchido quando disponível; upload não falha sem EXIF.
- [ ] `GET /files?folder_id=X` e `GET /photos?limit=&offset=` paginam corretamente.
- [ ] `GET /files/:id/download` faz streaming (`Content-Length` correto, `Content-Disposition`).
- [ ] Migrates rodam automaticamente no boot (`PRAGMA journal_mode=WAL`, `busy_timeout=5000` aplicados).
- [ ] `README.md` + `.env.example` presentes, com `curl` copy-paste funcionando.
- [ ] Nenhum `unwrap()` em path de request; erros viram `tracing::warn!/error!` + JSON `4xx/5xx`.

---

## 11. Riscos e Mitigações

| Risco | Mitigação |
|-------|-----------|
| **Race em dedup** (rename vs exists) | `rename` atômico + `try_exists` + tratar `AlreadyExists` como dedup |
| **FS e DB dessincronizados** (crash entre COMMIT e unlink) | GC periódico de blobs órfãos (scan `blobs/` vs `SELECT sha`); não crítico para MVP |
| **Imagem maliciosa** (zip-bomb, dimensões gigantes) | `image` com limite de pixels (ex.: 50 MP) dentro de `spawn_blocking`; `catch_unwind` + `warn!` |
| **EXIF malformado** | `kamadak-exif` já retorna `Err`; tratar como `None` |
| **SQLite BUSY** sob carga | `WAL` + `busy_timeout=5000` + `max_connections=5` + `BEGIN IMMEDIATE` em delete |
| **tmp lotado** | Nome `<uuid>.part` único, `remove_file` em todo `Err` path + limpeza de mtime >24h no boot |
| **API_SECRET vazado em log** | Nunca logar header `Authorization`; filtrar em `TraceLayer` se necessário |

---

## 12. Próximos Passos (pós-MVP, fora do escopo atual)

- Pastas: `DELETE /folders/:id` recursivo ou `RESTRICT` + `MOVE /folders/:id`
- Arquivos: `PATCH /files/:id` (renomear/mover), `GET /files/:id` (metadata)
- Busca e filtros: `?q=` + `mime_type` + intervalo de `taken_at`
- Thumbs múltiplos tamanhos (`sm/md/lg`) + `Accept: image/webp`
- Video thumbs (ffmpeg em `spawn_blocking`)
- Trash/soft-delete + GC assíncrono
- Multi-usuário / JWT + quotas
- S3 backend opcional (feature flag)

---

## 13. O Que Será Entregue Exatamente (checklist de arquivos)

```
Orbit/
├── Cargo.toml
├── Cargo.lock
├── .env.example
├── .gitignore          # /data, /target, .env
├── README.md           # como rodar + curl
├── migrations/
│   └── 001_init.sql
└── src/
    ├── main.rs
    ├── config.rs
    ├── db.rs
    ├── models.rs
    ├── storage.rs
    ├── media.rs
    ├── handlers.rs
    └── auth.rs
```

Cada arquivo seguirá as regras acima (WAL, `spawn_blocking`, streaming, transações). A implementação começará pela **Fase 0** assim que este planejamento for aprovado.

---

> **Aguardando aprovação:** Este documento é o planejamento solicitado — nenhum código foi escrito ainda. Ao confirmar, inicio a implementação na ordem das Fases 0→5, com commits incrementais por fase e `curl` validado a cada etapa.
