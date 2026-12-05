use axum::{
    body::Body,
    extract::{Multipart, Path, Query, State},
    http::{header, StatusCode},
    response::IntoResponse,
    Json,
};
use chrono::Utc;
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;
use tokio_util::io::ReaderStream;
use uuid::Uuid;

use crate::models::{CreateFolderRequest, Folder, HealthResponse, ListFilesQuery, ListFilesResponse, ListPhotosQuery};
use crate::storage;
use crate::AppState;

// -------- Error handling --------

pub struct AppError {
    pub status: StatusCode,
    pub message: String,
}

impl AppError {
    pub fn new(status: StatusCode, msg: impl Into<String>) -> Self {
        Self {
            status,
            message: msg.into(),
        }
    }
    pub fn bad_request(msg: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, msg)
    }
    pub fn not_found(msg: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, msg)
    }
    pub fn internal(msg: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, msg)
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> axum::response::Response {
        let body = Json(json!({ "error": self.message }));
        (self.status, body).into_response()
    }
}

impl From<std::io::Error> for AppError {
    fn from(e: std::io::Error) -> Self {
        tracing::error!("io error: {}", e);
        Self::internal(format!("io error: {}", e))
    }
}

impl From<sqlx::Error> for AppError {
    fn from(e: sqlx::Error) -> Self {
        tracing::error!("db error: {}", e);
        Self::internal(format!("db error: {}", e))
    }
}

impl From<anyhow::Error> for AppError {
    fn from(e: anyhow::Error) -> Self {
        tracing::error!("internal error: {}", e);
        Self::internal(e.to_string())
    }
}

// -------- Helpers --------

fn clamp_limit(limit: Option<i64>, default: i64, max: i64) -> i64 {
    let l = limit.unwrap_or(default);
    l.clamp(1, max)
}
fn clamp_offset(offset: Option<i64>) -> i64 {
    offset.unwrap_or(0).max(0)
}

// -------- GET /health --------

pub async fn health(State(state): State<AppState>) -> impl IntoResponse {
    // Verifica storage
    let storage_ok = tokio::fs::metadata(&state.storage_path).await.is_ok();

    // Verifica DB com SELECT 1
    let db_ok = sqlx::query("SELECT 1")
        .execute(&state.pool)
        .await
        .is_ok();

    let (status_code, body) = if storage_ok && db_ok {
        (
            StatusCode::OK,
            Json(json!({
                "status": "ok",
                "storage": "ok",
                "db": "ok"
            })),
        )
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "status": "degraded",
                "storage": if storage_ok { "ok" } else { "unavailable" },
                "db": if db_ok { "ok" } else { "unavailable" }
            })),
        )
    };

    (status_code, body)
}

// -------- POST /folders --------

pub async fn create_folder(
    State(state): State<AppState>,
    Json(body): Json<CreateFolderRequest>,
) -> Result<impl IntoResponse, AppError> {
    let name = body.name.trim().to_string();
    if name.is_empty() {
        return Err(AppError::bad_request("name cannot be empty"));
    }
    if name.len() > 255 {
        return Err(AppError::bad_request("name too long (max 255)"));
    }

    if let Some(ref parent_id) = body.parent_id {
        // Valida parent existe
        let exists: Option<(String,)> =
            sqlx::query_as("SELECT id FROM folders WHERE id = ?")
                .bind(parent_id)
                .fetch_optional(&state.pool)
                .await
                .map_err(AppError::from)?;
        if exists.is_none() {
            return Err(AppError::not_found("parent folder not found"));
        }
    }

    let id = Uuid::new_v4().to_string();
    let created_at = Utc::now().to_rfc3339();

    sqlx::query("INSERT INTO folders (id, name, parent_id, created_at) VALUES (?, ?, ?, ?)")
        .bind(&id)
        .bind(&name)
        .bind(&body.parent_id)
        .bind(&created_at)
        .execute(&state.pool)
        .await
        .map_err(AppError::from)?;

    let folder = Folder {
        id: id.clone(),
        name,
        parent_id: body.parent_id,
        created_at,
    };

    tracing::info!("folder created {}", id);
    Ok((StatusCode::CREATED, Json(folder)))
}

// -------- POST /files/upload --------

pub async fn upload_file(
    State(state): State<AppState>,
    mut multipart: Multipart,
) -> Result<impl IntoResponse, AppError> {
    let mut folder_id: Option<String> = None;
    let mut file_name: Option<String> = None;
    let mut mime_type: Option<String> = None;
    let mut tmp_path: Option<std::path::PathBuf> = None;
    let mut hasher = Sha256::new();
    let mut size_bytes: i64 = 0;
    let mut file_found = false;
    let mut tmp_file: Option<tokio::fs::File> = None;

    // Itera campos do multipart em streaming
    while let Some(field) = multipart
        .next_field()
        .await
        .map_err(|e| AppError::bad_request(format!("multipart error: {}", e)))?
    {
        let field_name = field.name().unwrap_or("").to_string();

        if field_name == "folder_id" {
            // Campo texto opcional
            let text = field
                .text()
                .await
                .map_err(|e| AppError::bad_request(format!("folder_id read error: {}", e)))?;
            let t = text.trim().to_string();
            if !t.is_empty() {
                folder_id = Some(t);
            }
        } else if field_name == "file" {
            if file_found {
                // Ignora segundo arquivo se vier mais de um; apenas o primeiro é considerado
                tracing::warn!("upload: multiple file fields, ignoring extras");
                continue;
            }
            file_found = true;
            file_name = field.file_name().map(|s| s.to_string());
            mime_type = field.content_type().map(|ct| ct.to_string());

            // Cria arquivo temporário
            let tmp = storage::tmp_path(&state.storage_path);
            // Garante diretório tmp existe (caso não tenha sido criado)
            if let Some(parent) = tmp.parent() {
                tokio::fs::create_dir_all(parent).await.map_err(AppError::from)?;
            }
            let f = tokio::fs::File::create(&tmp).await.map_err(AppError::from)?;
            tmp_file = Some(f);
            tmp_path = Some(tmp);

            // O campo `field` agora será consumido em chunks
            // Precisamos re-obter o field mutável; mas já temos `field` — vamos fazer loop de chunks
            // Como `field` é movido para dentro deste branch, fazemos chunk loop aqui
            // Nota: field ainda é acessível via mutable reference dentro deste if
            let mut f = tmp_file.take().unwrap();
            let mut field = field; // shadow para uso mutável
            while let Some(chunk) = field
                .chunk()
                .await
                .map_err(|e| AppError::bad_request(format!("chunk read error: {}", e)))?
            {
                f.write_all(&chunk).await.map_err(AppError::from)?;
                hasher.update(&chunk);
                size_bytes += chunk.len() as i64;
                // Opcional: limite de tamanho (ex: 500 MB)
                // if size_bytes > 500*1024*1024 { ... }
            }
            f.flush().await.map_err(AppError::from)?;
            // f drop aqui
        } else {
            // Campo desconhecido — consome para não bloquear multipart
            tracing::warn!("upload: unknown field '{}', ignoring", field_name);
            // Consome campo ignorado
            let _ = field
                .bytes()
                .await
                .map_err(|e| AppError::bad_request(format!("field bytes error: {}", e)))?;
        }
    }

    if !file_found {
        return Err(AppError::bad_request("missing 'file' field in multipart"));
    }

    // Valida folder_id se fornecido
    if let Some(ref fid) = folder_id {
        let exists: Option<(String,)> =
            sqlx::query_as("SELECT id FROM folders WHERE id = ?")
                .bind(fid)
                .fetch_optional(&state.pool)
                .await
                .map_err(AppError::from)?;
        if exists.is_none() {
            // Limpa tmp em caso de erro de validação
            if let Some(tmp) = &tmp_path {
                let _ = tokio::fs::remove_file(tmp).await;
            }
            return Err(AppError::not_found("folder not found"));
        }
    }

    let tmp = tmp_path.ok_or_else(|| AppError::internal("tmp path missing after upload"))?;
    let sha256_hash = format!("{:x}", hasher.finalize());
    let final_mime = mime_type.unwrap_or_else(|| "application/octet-stream".to_string());
    let final_name = file_name
        .filter(|n| !n.trim().is_empty())
        .unwrap_or_else(|| "file".to_string());
    let is_media = if final_mime.starts_with("image/") { 1 } else { 0 };
    let id = Uuid::new_v4().to_string();
    let created_at = Utc::now().to_rfc3339();

    // Promoção CAS — ordem corrigida §2.1
    let blob_path = storage::blob_path(&state.storage_path, &sha256_hash);
    // Garante diretórios existem
    if let Some(parent) = blob_path.parent() {
        tokio::fs::create_dir_all(parent).await.map_err(AppError::from)?;
    }
    let thumb_path = storage::thumb_path(&state.storage_path, &sha256_hash);
    if let Some(parent) = thumb_path.parent() {
        tokio::fs::create_dir_all(parent).await.map_err(AppError::from)?;
    }

    storage::promote_blob(&tmp, &blob_path)
        .await
        .map_err(|e| AppError::internal(format!("failed to promote blob: {}", e)))?;

    // Insert files
    sqlx::query(
        "INSERT INTO files (id, name, folder_id, size_bytes, sha256_hash, mime_type, is_media, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
    )
    .bind(&id)
    .bind(&final_name)
    .bind(&folder_id)
    .bind(size_bytes)
    .bind(&sha256_hash)
    .bind(&final_mime)
    .bind(is_media)
    .bind(&created_at)
    .execute(&state.pool)
    .await
    .map_err(|e| {
        // Se falhar insert, não remove blob (pode ser referenciado por outro file)
        // Mas tmp já foi limpo; blob recém promovido pode ficar órfão se foi novo e insert falhou — opcional GC
        AppError::from(e)
    })?;

    tracing::info!(
        "file uploaded id={} name={} sha={} size={} media={} folder={:?}",
        id,
        final_name,
        sha256_hash,
        size_bytes,
        is_media,
        folder_id
    );

    // Processamento de mídia em spawn_blocking (obrigatório § media)
    let mut media_inserted: Option<crate::models::MediaMetadata> = None;

    if is_media == 1 {
        let blob_clone = blob_path.clone();
        let thumb_clone = thumb_path.clone();
        let sha_clone = sha256_hash.clone();

        // spawn_blocking para imagem + EXIF
        let media_result = tokio::task::spawn_blocking(move || {
            let mut width: Option<i64> = None;
            let mut height: Option<i64> = None;
            let mut camera_model: Option<String> = None;
            let mut taken_at: Option<String> = None;
            let mut thumb_path_str: Option<String> = None;

            // Thumbnail
            match crate::media::generate_thumbnail(&blob_clone, &thumb_clone) {
                Ok((w, h)) => {
                    width = Some(w as i64);
                    height = Some(h as i64);
                    thumb_path_str = Some(thumb_clone.to_string_lossy().to_string());
                    tracing::info!("thumbnail gerado para {} ({}x{})", sha_clone, w, h);
                }
                Err(e) => {
                    tracing::warn!("thumbnail failed for {}: {}", sha_clone, e);
                }
            }

            // EXIF
            if let Some(exif) = crate::media::extract_exif(&blob_clone) {
                if exif.taken_at.is_some() {
                    taken_at = exif.taken_at;
                }
                if exif.camera_model.is_some() {
                    camera_model = exif.camera_model;
                }
                if exif.width.is_some() {
                    width = exif.width.map(|v| v as i64);
                }
                if exif.height.is_some() {
                    height = exif.height.map(|v| v as i64);
                }
            }

            (width, height, camera_model, taken_at, thumb_path_str)
        })
        .await;

        match media_result {
            Ok((width, height, camera_model, taken_at, thumb_path_str)) => {
                // Insere media_metadata (warn-only em caso de falha)
                let res = sqlx::query(
                    "INSERT INTO media_metadata (file_id, taken_at, width, height, camera_model, thumb_path) VALUES (?, ?, ?, ?, ?, ?)"
                )
                .bind(&id)
                .bind(&taken_at)
                .bind(width)
                .bind(height)
                .bind(&camera_model)
                .bind(&thumb_path_str)
                .execute(&state.pool)
                .await;

                match res {
                    Ok(_) => {
                        tracing::info!("media_metadata inserido para file {}", id);
                        media_inserted = Some(crate::models::MediaMetadata {
                            file_id: id.clone(),
                            taken_at,
                            width,
                            height,
                            camera_model,
                            thumb_path: thumb_path_str,
                        });
                    }
                    Err(e) => {
                        tracing::warn!("falha ao inserir media_metadata para {}: {}", id, e);
                    }
                }
            }
            Err(e) => {
                tracing::warn!("spawn_blocking failed for media {}: {}", sha256_hash, e);
            }
        }
    }

    // Resposta: retorna file + media_metadata opcional
    // Busca file recém criado para garantir consistência
    let file: crate::models::File =
        sqlx::query_as("SELECT id, name, folder_id, size_bytes, sha256_hash, mime_type, is_media, created_at FROM files WHERE id = ?")
            .bind(&id)
            .fetch_one(&state.pool)
            .await
            .map_err(AppError::from)?;

    // Se media_inserted ainda None mas is_media, tenta buscar (caso já existisse? não, mas para fallback)
    let media_meta: Option<crate::models::MediaMetadata> = if is_media == 1 {
        if media_inserted.is_some() {
            media_inserted
        } else {
            sqlx::query_as("SELECT file_id, taken_at, width, height, camera_model, thumb_path FROM media_metadata WHERE file_id = ?")
                .bind(&id)
                .fetch_optional(&state.pool)
                .await
                .map_err(AppError::from)?
        }
    } else {
        None
    };

    let resp = json!({
        "file": file,
        "media_metadata": media_meta
    });

    Ok((StatusCode::CREATED, Json(resp)))
}

// -------- GET /files --------

pub async fn list_files(
    State(state): State<AppState>,
    Query(q): Query<ListFilesQuery>,
) -> Result<impl IntoResponse, AppError> {
    let limit = clamp_limit(q.limit, 50, 100);
    let offset = clamp_offset(q.offset);

    // Valida folder_id se fornecido
    if let Some(ref fid) = q.folder_id {
        let exists: Option<(String,)> =
            sqlx::query_as("SELECT id FROM folders WHERE id = ?")
                .bind(fid)
                .fetch_optional(&state.pool)
                .await
                .map_err(AppError::from)?;
        if exists.is_none() {
            return Err(AppError::not_found("folder not found"));
        }
    }

    let folders: Vec<Folder> = if let Some(ref fid) = q.folder_id {
        sqlx::query_as("SELECT id, name, parent_id, created_at FROM folders WHERE parent_id = ? ORDER BY created_at ASC LIMIT ? OFFSET ?")
            .bind(fid)
            .bind(limit)
            .bind(offset)
            .fetch_all(&state.pool)
            .await
            .map_err(AppError::from)?
    } else {
        sqlx::query_as("SELECT id, name, parent_id, created_at FROM folders WHERE parent_id IS NULL ORDER BY created_at ASC LIMIT ? OFFSET ?")
            .bind(limit)
            .bind(offset)
            .fetch_all(&state.pool)
            .await
            .map_err(AppError::from)?
    };

    let files: Vec<crate::models::File> = if let Some(ref fid) = q.folder_id {
        sqlx::query_as("SELECT id, name, folder_id, size_bytes, sha256_hash, mime_type, is_media, created_at FROM files WHERE folder_id = ? ORDER BY created_at DESC LIMIT ? OFFSET ?")
            .bind(fid)
            .bind(limit)
            .bind(offset)
            .fetch_all(&state.pool)
            .await
            .map_err(AppError::from)?
    } else {
        sqlx::query_as("SELECT id, name, folder_id, size_bytes, sha256_hash, mime_type, is_media, created_at FROM files WHERE folder_id IS NULL ORDER BY created_at DESC LIMIT ? OFFSET ?")
            .bind(limit)
            .bind(offset)
            .fetch_all(&state.pool)
            .await
            .map_err(AppError::from)?
    };

    let resp = ListFilesResponse { folders, files };
    Ok(Json(resp))
}

// -------- GET /files/:id/download --------

pub async fn download_file(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, AppError> {
    let file: Option<crate::models::File> =
        sqlx::query_as("SELECT id, name, folder_id, size_bytes, sha256_hash, mime_type, is_media, created_at FROM files WHERE id = ?")
            .bind(&id)
            .fetch_optional(&state.pool)
            .await
            .map_err(AppError::from)?;

    let file = file.ok_or_else(|| AppError::not_found("file not found"))?;

    let blob_path = storage::blob_path(&state.storage_path, &file.sha256_hash);

    let f = tokio::fs::File::open(&blob_path)
        .await
        .map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                AppError::not_found("blob not found on disk")
            } else {
                AppError::internal(format!("failed to open blob: {}", e))
            }
        })?;

    let stream = ReaderStream::new(f);
    let body = Body::from_stream(stream);

    // Headers
    let mime = file.mime_type.clone();
    let disposition = format!("attachment; filename=\"{}\"", file.name.replace('"', "_"));

    let headers = [
        (header::CONTENT_TYPE, mime),
        (header::CONTENT_LENGTH, file.size_bytes.to_string()),
        (header::CONTENT_DISPOSITION, disposition),
    ];

    Ok((headers, body))
}

// -------- DELETE /files/:id --------

pub async fn delete_file(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, AppError> {
    // Transação com BEGIN IMMEDIATE para controle de concorrência (correção §2.2 + §3.3).
    // Usamos conexão dedicada + BEGIN IMMEDIATE explícito para garantir lock RESERVED,
    // evitando SQLITE_BUSY em concorrência de escrita. busy_timeout=5000 dá retry.
    let mut conn = state.pool.acquire().await.map_err(AppError::from)?;
    if let Err(e) = sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await {
        return Err(AppError::internal(format!("failed to begin transaction: {}", e)));
    }

    // Dentro da transação: buscar sha256_hash (404 se não existir)
    let row: Option<(String,)> = match sqlx::query_as("SELECT sha256_hash FROM files WHERE id = ?")
        .bind(&id)
        .fetch_optional(&mut *conn)
        .await
    {
        Ok(r) => r,
        Err(e) => {
            let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
            return Err(AppError::from(e));
        }
    };

    let sha = match row {
        Some((sha,)) => sha,
        None => {
            let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
            return Err(AppError::not_found("file not found"));
        }
    };

    // DELETE files (media_metadata via ON DELETE CASCADE — sem DELETE explícito, correção §2.2)
    if let Err(e) = sqlx::query("DELETE FROM files WHERE id = ?")
        .bind(&id)
        .execute(&mut *conn)
        .await
    {
        let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
        return Err(AppError::from(e));
    }

    // COUNT restantes com mesmo sha (dentro da mesma transação, evita corrida)
    let count: (i64,) = match sqlx::query_as("SELECT COUNT(*) FROM files WHERE sha256_hash = ?")
        .bind(&sha)
        .fetch_one(&mut *conn)
        .await
    {
        Ok(c) => c,
        Err(e) => {
            let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
            return Err(AppError::from(e));
        }
    };

    if let Err(e) = sqlx::query("COMMIT").execute(&mut *conn).await {
        let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
        return Err(AppError::internal(format!("commit failed: {}", e)));
    }

    let remaining = count.0;

    tracing::info!("file {} deleted (sha={}, remaining={})", id, sha, remaining);

    // Pós-COMMIT: GC físico se órfão (fora da transação, FS não é transacional)
    if remaining == 0 {
        let blob_path = storage::blob_path(&state.storage_path, &sha);
        let thumb_path = storage::thumb_path(&state.storage_path, &sha);

        match tokio::fs::remove_file(&blob_path).await {
            Ok(_) => tracing::info!("blob removido {}", blob_path.display()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                tracing::warn!("blob já ausente {}", blob_path.display())
            }
            Err(e) => tracing::warn!("falha ao remover blob {}: {}", blob_path.display(), e),
        }

        match tokio::fs::remove_file(&thumb_path).await {
            Ok(_) => tracing::info!("thumb removido {}", thumb_path.display()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => tracing::warn!("falha ao remover thumb {}: {}", thumb_path.display(), e),
        }
    }

    Ok(StatusCode::NO_CONTENT)
}

// -------- GET /photos --------

pub async fn list_photos(
    State(state): State<AppState>,
    Query(q): Query<ListPhotosQuery>,
) -> Result<impl IntoResponse, AppError> {
    let limit = clamp_limit(q.limit, 50, 100);
    let offset = clamp_offset(q.offset);

    // Lista arquivos com is_media=1 ordenados por taken_at DESC, created_at DESC
    // LEFT JOIN media_metadata para ordenação por taken_at
    let rows: Vec<crate::models::File> = sqlx::query_as(
        r#"
        SELECT f.id, f.name, f.folder_id, f.size_bytes, f.sha256_hash, f.mime_type, f.is_media, f.created_at
        FROM files f
        LEFT JOIN media_metadata m ON m.file_id = f.id
        WHERE f.is_media = 1
        ORDER BY m.taken_at DESC, f.created_at DESC
        LIMIT ? OFFSET ?
        "#
    )
    .bind(limit)
    .bind(offset)
    .fetch_all(&state.pool)
    .await
    .map_err(AppError::from)?;

    Ok(Json(json!({ "files": rows, "total": rows.len() })))
}

// -------- GET /photos/:id/thumb --------

pub async fn get_thumb(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, AppError> {
    // Busca file e sha
    let file: Option<crate::models::File> =
        sqlx::query_as("SELECT id, name, folder_id, size_bytes, sha256_hash, mime_type, is_media, created_at FROM files WHERE id = ? AND is_media = 1")
            .bind(&id)
            .fetch_optional(&state.pool)
            .await
            .map_err(AppError::from)?;

    let file = file.ok_or_else(|| AppError::not_found("photo not found or not a media file"))?;

    let sha = file.sha256_hash.clone();

    // Tenta thumb
    let thumb_path = storage::thumb_path(&state.storage_path, &sha);
    let blob_path = storage::blob_path(&state.storage_path, &sha);

    // Busca thumb_path salvo em media_metadata (se houver)
    let meta: Option<crate::models::MediaMetadata> =
        sqlx::query_as("SELECT file_id, taken_at, width, height, camera_model, thumb_path FROM media_metadata WHERE file_id = ?")
            .bind(&id)
            .fetch_optional(&state.pool)
            .await
            .map_err(AppError::from)?;

    // Prioridade: thumb_path do banco se existir e arquivo existir, senão thumbs/<sha>.jpg, senão fallback blob
    let mut candidate: Option<std::path::PathBuf> = None;

    if let Some(m) = &meta {
        if let Some(tp) = &m.thumb_path {
            let p = std::path::PathBuf::from(tp);
            if tokio::fs::try_exists(&p).await.unwrap_or(false) {
                candidate = Some(p);
            }
        }
    }

    if candidate.is_none() && tokio::fs::try_exists(&thumb_path).await.unwrap_or(false) {
        candidate = Some(thumb_path.clone());
    }

    let (path, content_type) = if let Some(p) = candidate {
        (p, "image/jpeg".to_string())
    } else {
        // Fallback para original
        tracing::warn!("thumb não encontrado para {}, fallback para blob original", id);
        (blob_path, file.mime_type.clone())
    };

    let f = tokio::fs::File::open(&path).await.map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            AppError::not_found("thumbnail and original not found on disk")
        } else {
            AppError::internal(format!("failed to open thumb/blob: {}", e))
        }
    })?;

    let stream = ReaderStream::new(f);
    let body = Body::from_stream(stream);

    let headers = [(header::CONTENT_TYPE, content_type)];

    Ok((headers, body))
}
