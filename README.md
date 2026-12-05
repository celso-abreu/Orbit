# Orbit — Servidor Self-Hosted (Drive + Fotos)

Backend em **Rust (Axum + Tokio + SQLite)** com **Content-Addressable Storage (CAS)** por `SHA-256`, deduplicação automática, streaming sem `Vec<u8>` e galeria de mídia com thumbnails/EXIF.

> Planejamento detalhado (com correções §2.1–2.3) em [`PLANEJAMENTO_SERVIDOR_ORBIT.md`](./PLANEJAMENTO_SERVIDOR_ORBIT.md).

## Stack

- Rust 2021, Tokio full, Axum 0.7 (multipart streaming, `DefaultBodyLimit::disable()` só no upload)
- SQLite via `sqlx` com `PRAGMA journal_mode=WAL`, `busy_timeout=5000`, `foreign_keys=ON`, `synchronous=NORMAL` e migrations automáticas
- Hash streaming `sha2` (SHA-256 em chunks)
- UUID v4 como `TEXT`
- `image` + `kamadak-exif` em `tokio::task::spawn_blocking` (thumbnail 320x320 JPEG, EXIF sem abortar upload)

## Estrutura CAS em Disco

```
<STORAGE_PATH>/
├── blobs/<sha256>        # conteúdo imutável
├── thumbs/<sha256>.jpg   # thumbnail (se imagem)
└── tmp/<uuid>.part       # upload em progresso
```

Fluxo upload corrigido (§2.1): grava `tmp` + `Sha256::update` por chunk → EOF → `finalize()` → verifica `blobs/<sha>` → `rename` ou `remove_file` dedup. Deleção segura (§2.2): `BEGIN IMMEDIATE` → `SELECT sha` → `DELETE files` (CASCADE em `media_metadata`) → `COUNT(*)` → `COMMIT` → `remove_file` apenas se `count==0` pós-commit.

## Modelo de Dados

`migrations/001_init.sql`:

- `folders(id TEXT PK, name TEXT, parent_id FK, created_at TEXT)`
- `files(id TEXT PK, name, folder_id FK, size_bytes INT, sha256_hash TEXT, mime_type TEXT, is_media INT 0/1, created_at TEXT)` + índices `folder_id`, `sha256`, `is_media`
- `media_metadata(file_id PK FK CASCADE, taken_at TEXT, width INT, height INT, camera_model TEXT, thumb_path TEXT)`

## Como Rodar

```bash
cp .env.example .env
# edite API_SECRET em .env
cargo run
# ou release
cargo build --release
./target/release/orbit-server
```

Env:

```env
DATABASE_URL=sqlite://./data/orbit.db?mode=rwc
STORAGE_PATH=./data/storage
API_SECRET=troque-este-segredo-super-forte
PORT=3000
RUST_LOG=info
```

Servidor em `0.0.0.0:3000`, `GET /health` sem auth, demais com `Authorization: Bearer <API_SECRET>`.

## Endpoints

| Método | Rota | Auth | Descrição |
|--------|------|------|-----------|
| GET | `/health` | não | `{"status":"ok","storage":"ok","db":"ok"}` ou 503 degraded |
| POST | `/folders` | sim | `{"name","parent_id?"}` → 201 folder |
| POST | `/files/upload` | sim | `multipart: file=@..., folder_id?` → 201 {file, media_metadata?} |
| GET | `/files?folder_id=&limit=50&offset=0` | sim | `{folders:[], files:[]}` (raiz quando omitido) |
| GET | `/files/:id/download` | sim | streaming `Body::from_stream(ReaderStream)` |
| DELETE | `/files/:id` | sim | remove + GC blob/thumb se órfão → 204 |
| GET | `/photos?limit=&offset=` | sim | `is_media=1` ordenado `taken_at DESC, created_at DESC` |
| GET | `/photos/:id/thumb` | sim | thumb JPEG ou fallback original |

## Exemplos curl

```bash
API=http://localhost:3000
SECRET=troque-este-segredo-super-forte

# health (sem auth)
curl $API/health

# criar pasta
curl -X POST $API/folders \
  -H "Authorization: Bearer $SECRET" \
  -H "Content-Type: application/json" \
  -d '{"name":"Viagem 2024"}'

# criar subpasta
curl -X POST $API/folders \
  -H "Authorization: Bearer $SECRET" \
  -H "Content-Type: application/json" \
  -d '{"name":"Praia","parent_id":"<uuid-da-pasta-pai>"}'

# upload (pasta opcional)
curl -X POST $API/files/upload \
  -H "Authorization: Bearer $SECRET" \
  -F "file=@/tmp/foto.jpg;type=image/jpeg" \
  -F "folder_id=<uuid>"

# upload genérico (sem pasta)
curl -X POST $API/files/upload \
  -H "Authorization: Bearer $SECRET" \
  -F "file=@/tmp/doc.pdf"

# listar raiz
curl "$API/files?limit=20&offset=0" -H "Authorization: Bearer $SECRET"

# listar pasta específica
curl "$API/files?folder_id=<uuid>" -H "Authorization: Bearer $SECRET"

# download (streaming)
curl -L "$API/files/<file_id>/download" -H "Authorization: Bearer $SECRET" -o saida.bin

# deletar (seguro, CAS GC)
curl -X DELETE "$API/files/<file_id>" -H "Authorization: Bearer $SECRET" -v

# galeria de fotos
curl "$API/photos?limit=20&offset=0" -H "Authorization: Bearer $SECRET"

# thumbnail (ou fallback para original)
curl "$API/photos/<file_id>/thumb" -H "Authorization: Bearer $SECRET" -o thumb.jpg
```

## Concorrência e Segurança

- `PRAGMA journal_mode=WAL` + `busy_timeout=5000` + `max_connections=5` + `BEGIN IMMEDIATE` evita `SQLITE_BUSY`
- Deduplicação atomica via `rename` + tratamento de corrida `AlreadyExists` (Unix `rename` sobrescreve — conteúdo idêntico, seguro)
- Deleção pós-`COMMIT` ignora `NotFound`
- Auth `Bearer <API_SECRET>` em todas exceto `/health`; path em FS sempre por `sha256` hex (sem `name` → sem traversal)
- `spawn_blocking` obrigatório para `image`/`exif`; falhas de mídia → `tracing::warn!` sem abortar upload
- `DefaultBodyLimit::disable()` apenas em `/files/upload`

## Módulos

```
src/
├── main.rs
├── config.rs
├── db.rs
├── models.rs
├── storage.rs
├── media.rs
├── handlers.rs
└── auth.rs
```

## Desenvolvimento

```bash
cargo fmt
cargo clippy
cargo run
# testes manuais com curl acima
# teste dedup: upload mesmo arquivo 2x → um blob, COUNT(*) 2; delete um → blob permanece; delete último → blob+thumb removidos
# teste concorrente: dois uploads idênticos simultâneos / dois deletes do último referenciador
```

## Próximos Passos (fora do MVP)

Pastas `DELETE/MOVE`, `PATCH /files/:id`, busca `?q=`, múltiplos tamanhos de thumb, video thumbs (ffmpeg), trash, JWT multi-usuário, S3.
