use std::path::Path;

#[derive(Debug, Clone)]
pub struct ExifData {
    pub taken_at: Option<String>,
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub camera_model: Option<String>,
}

/// Gera thumbnail JPEG 320x320 preservando aspecto.
/// Deve ser chamado dentro de tokio::task::spawn_blocking.
pub fn generate_thumbnail(blob_path: &Path, thumb_path: &Path) -> anyhow::Result<(u32, u32)> {
    // CAS blobs não têm extensão; usar guessed format via magic bytes (correção para blobs/<sha256>)
    let img = image::ImageReader::open(blob_path)?
        .with_guessed_format()?
        .decode()?;
    // thumbnail preserva aspecto, max 320x320
    let thumb = img.thumbnail(320, 320);
    // Garante diretório pai
    if let Some(parent) = thumb_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    thumb.save_with_format(thumb_path, image::ImageFormat::Jpeg)?;
    Ok((thumb.width(), thumb.height()))
}

/// Extrai EXIF quando disponível. Retorna None se não for JPEG ou sem EXIF.
/// Deve ser chamado dentro de spawn_blocking (I/O bloqueante).
pub fn extract_exif(blob_path: &Path) -> Option<ExifData> {
    let file = std::fs::File::open(blob_path).ok()?;
    let mut buf = std::io::BufReader::new(&file);
    let exif_reader = exif::Reader::new();
    let exif = exif_reader.read_from_container(&mut buf).ok()?;

    // taken_at: DateTimeOriginal (0x9003) preferível, fallback DateTime (0x0132)
    let taken_at = exif
        .get_field(exif::Tag::DateTimeOriginal, exif::In::PRIMARY)
        .or_else(|| exif.get_field(exif::Tag::DateTime, exif::In::PRIMARY))
        .map(|f| f.display_value().to_string());

    // camera_model: Model (0x0110)
    let camera_model = exif
        .get_field(exif::Tag::Model, exif::In::PRIMARY)
        .map(|f| f.display_value().to_string().trim().to_string())
        .filter(|s| !s.is_empty());

    // width/height: PixelXDimension (0xA002) / PixelYDimension (0xA003)
    let width = exif
        .get_field(exif::Tag::PixelXDimension, exif::In::PRIMARY)
        .and_then(|f| f.value.get_uint(0));
    let height = exif
        .get_field(exif::Tag::PixelYDimension, exif::In::PRIMARY)
        .and_then(|f| f.value.get_uint(0));

    // Alguns arquivos têm ImageWidth/Height em PRIMARY (0x0100/0x0101) — fallback
    let width = width.or_else(|| {
        exif.get_field(exif::Tag::ImageWidth, exif::In::PRIMARY)
            .and_then(|f| f.value.get_uint(0))
    });
    let height = height.or_else(|| {
        exif.get_field(exif::Tag::ImageLength, exif::In::PRIMARY)
            .and_then(|f| f.value.get_uint(0))
    });

    // Normaliza taken_at para tentar converter em RFC3339 se possível, senão mantém string EXIF (ex: "2024:01:02 15:04:05")
    let taken_at = taken_at.map(|s| normalize_exif_datetime(&s));

    Some(ExifData {
        taken_at,
        width,
        height,
        camera_model,
    })
}

fn normalize_exif_datetime(s: &str) -> String {
    // EXIF vem como "2024:01:02 15:04:05" ou com timezone; tenta converter para RFC3339
    // Se falhar, retorna string original
    // Formatos comuns: "YYYY:MM:DD HH:MM:SS"
    if let Ok(dt) = chrono::NaiveDateTime::parse_from_str(s.trim_matches('"'), "%Y:%m:%d %H:%M:%S") {
        // Assume UTC se sem tz
        let utc = dt.and_utc();
        return utc.to_rfc3339();
    }
    // Tenta já RFC3339
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
        return dt.to_rfc3339();
    }
    s.trim_matches('"').to_string()
}
