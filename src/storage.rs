use std::path::{Path, PathBuf};
use tokio::fs;
use uuid::Uuid;

/// Estrutura CAS:
/// <STORAGE_PATH>/blobs/<sha256>
/// <STORAGE_PATH>/thumbs/<sha256>.jpg
/// <STORAGE_PATH>/tmp/<uuid>.part

pub fn blob_path(storage_path: &Path, sha256: &str) -> PathBuf {
    storage_path.join("blobs").join(sha256)
}

pub fn thumb_path(storage_path: &Path, sha256: &str) -> PathBuf {
    storage_path.join("thumbs").join(format!("{}.jpg", sha256))
}

pub fn tmp_path(storage_path: &Path) -> PathBuf {
    let id = Uuid::new_v4().to_string();
    storage_path.join("tmp").join(format!("{}.part", id))
}

pub async fn ensure_dirs(storage_path: &Path) -> std::io::Result<()> {
    fs::create_dir_all(storage_path.join("blobs")).await?;
    fs::create_dir_all(storage_path.join("thumbs")).await?;
    fs::create_dir_all(storage_path.join("tmp")).await?;
    Ok(())
}

/// Promove arquivo temporário para blobs/<sha> com deduplicação.
/// Retorna true se houve deduplicação (blob já existia), false se foi promovido.
pub async fn promote_blob(tmp: &Path, blob: &Path) -> std::io::Result<bool> {
    // Verifica existência primeiro (ordem corrigida §2.1)
    let exists = fs::try_exists(blob).await.unwrap_or(false);
    if exists {
        // Deduplicado — remove temporário
        let _ = fs::remove_file(tmp).await;
        return Ok(true);
    }

    match fs::rename(tmp, blob).await {
        Ok(_) => Ok(false),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            // Corrida: outro upload criou o blob entre try_exists e rename
            let _ = fs::remove_file(tmp).await;
            Ok(true)
        }
        Err(e) => {
            // No Unix, rename sobrescreve destino sem erro; então AlreadyExists raramente ocorre.
            // Se falhar por outro motivo, tenta verificar se blob agora existe (corrida com overwrite)
            // e trata como dedup para não deixar tmp órfão em caso de sucesso da corrida.
            // Caso contrário, propaga erro.
            let now_exists = fs::try_exists(blob).await.unwrap_or(false);
            if now_exists {
                let _ = fs::remove_file(tmp).await;
                // Se o rename falhou mas blob existe, consideramos dedup para não vazar tmp
                // Mas se o erro não foi NotFound/AlreadyExists, melhor propagar?
                // Decidimos: se blob existe, limpamos tmp e retornamos dedup, mas logamos warning.
                tracing::warn!("promote_blob rename erro mas blob já existe (corrida?): {} -> {}: {}", tmp.display(), blob.display(), e);
                Ok(true)
            } else {
                Err(e)
            }
        }
    }
}
