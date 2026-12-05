-- Orbit — schema inicial (Drive + Fotos)
-- Requisitos §2 do planejamento corrigido

PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS folders (
    id          TEXT PRIMARY KEY NOT NULL,
    name        TEXT NOT NULL,
    parent_id   TEXT NULL REFERENCES folders(id) ON DELETE SET NULL,
    created_at  TEXT NOT NULL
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
