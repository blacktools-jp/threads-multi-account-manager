#[cfg(unix)]
use std::ffi::CString;
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use rand::{RngCore, rngs::OsRng};
use sea_orm::{ConnectionTrait, DatabaseBackend, DatabaseConnection, DbErr, Statement, Value};
use serde::Deserialize;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    process::Command,
    sync::{OwnedSemaphorePermit, Semaphore},
    time::timeout,
};

const IMAGE_MAX_BYTES: u64 = 8 * 1024 * 1024;
const DEFAULT_UPLOAD_CONCURRENCY: usize = 4;

#[derive(Debug, Clone, PartialEq)]
pub struct MediaAsset {
    pub id: String,
    pub access_token: String,
    pub kind: String,
    pub original_filename: String,
    pub mime_type: String,
    pub byte_size: u64,
    pub storage_key: String,
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub duration_sec: Option<f64>,
}

#[async_trait::async_trait]
pub trait MediaStorage: Send + Sync {
    fn path_for_key(&self, storage_key: &str) -> Result<PathBuf, MediaError>;
    async fn delete(&self, storage_key: &str) -> Result<(), MediaError>;
}

#[derive(Debug, thiserror::Error)]
pub enum MediaError {
    #[error("media format is unsupported")]
    UnsupportedFormat,
    #[error("media exceeds its configured size limit")]
    TooLarge,
    #[error("image dimensions are outside the supported range")]
    InvalidImageDimensions,
    #[error("image aspect ratio exceeds 10:1")]
    InvalidAspectRatio,
    #[error("available disk space is insufficient")]
    DiskInsufficient,
    #[error("upload capacity is full")]
    Busy,
    #[error("media metadata could not be validated")]
    InvalidMetadata,
    #[error("ffprobe is missing or failed")]
    ProbeFailed,
    #[error("ffprobe exceeded its configured timeout")]
    ProbeTimeout,
    #[error("media file operation failed")]
    Io(#[from] std::io::Error),
}

#[derive(Clone)]
pub struct LocalMediaStorage {
    root: PathBuf,
    upload_slots: Arc<Semaphore>,
    probe_slots: Arc<Semaphore>,
    video_max_bytes: u64,
    probe_timeout: Duration,
    ffprobe_path: PathBuf,
}

impl LocalMediaStorage {
    pub fn new(
        root: PathBuf,
        video_max_mb: u64,
        probe_timeout_sec: u64,
        probe_max_concurrency: usize,
    ) -> Self {
        Self::with_tools(
            root,
            video_max_mb,
            probe_timeout_sec,
            probe_max_concurrency,
            "ffprobe",
        )
    }

    pub fn with_tools(
        root: PathBuf,
        video_max_mb: u64,
        probe_timeout_sec: u64,
        probe_max_concurrency: usize,
        ffprobe_path: impl Into<PathBuf>,
    ) -> Self {
        Self {
            root,
            upload_slots: Arc::new(Semaphore::new(DEFAULT_UPLOAD_CONCURRENCY)),
            probe_slots: Arc::new(Semaphore::new(probe_max_concurrency.clamp(1, 4))),
            video_max_bytes: video_max_mb.saturating_mul(1024 * 1024),
            probe_timeout: Duration::from_secs(probe_timeout_sec.clamp(5, 30)),
            ffprobe_path: ffprobe_path.into(),
        }
    }

    pub async fn probe_available(&self) -> Result<(), MediaError> {
        let result = timeout(
            self.probe_timeout,
            Command::new(&self.ffprobe_path)
                .arg("-version")
                .kill_on_drop(true)
                .output(),
        )
        .await
        .map_err(|_| MediaError::ProbeTimeout)?
        .map_err(|_| MediaError::ProbeFailed)?;
        if result.status.success() {
            Ok(())
        } else {
            Err(MediaError::ProbeFailed)
        }
    }

    pub async fn store_image(
        &self,
        original_filename: &str,
        bytes: &[u8],
    ) -> Result<MediaAsset, MediaError> {
        let _permit = self.upload_permit()?;
        tokio::fs::create_dir_all(&self.root).await?;
        if bytes.len() as u64 > IMAGE_MAX_BYTES {
            return Err(MediaError::TooLarge);
        }
        self.ensure_disk_space(bytes.len() as u64).await?;
        let (mime_type, width, height) = verify_image(bytes)?;
        let id = uuid::Uuid::new_v4().to_string();
        let storage_key = format!("{id}.media");
        let (temporary, final_path) = self.paths(&storage_key)?;
        let result = async {
            tokio::fs::write(&temporary, bytes).await?;
            tokio::fs::rename(&temporary, &final_path).await?;
            Ok::<(), std::io::Error>(())
        }
        .await;
        if let Err(error) = result {
            let _ = tokio::fs::remove_file(&temporary).await;
            return Err(MediaError::Io(error));
        }
        Ok(MediaAsset {
            id,
            access_token: random_hex_token(),
            kind: "image".to_owned(),
            original_filename: safe_filename(original_filename),
            mime_type: mime_type.to_owned(),
            byte_size: bytes.len() as u64,
            storage_key,
            width: Some(width),
            height: Some(height),
            duration_sec: None,
        })
    }

    pub async fn store_video<R>(
        &self,
        original_filename: &str,
        planned_bytes: u64,
        reader: R,
    ) -> Result<MediaAsset, MediaError>
    where
        R: AsyncRead + Send,
    {
        let _permit = self.upload_permit()?;
        tokio::fs::create_dir_all(&self.root).await?;
        if planned_bytes == 0 || planned_bytes > self.video_max_bytes {
            return Err(MediaError::TooLarge);
        }
        self.ensure_disk_space(planned_bytes).await?;
        let id = uuid::Uuid::new_v4().to_string();
        let storage_key = format!("{id}.media");
        let (temporary, final_path) = self.paths(&storage_key)?;
        let write_result = async {
            let file = tokio::fs::File::create(&temporary).await?;
            let mut limited = Box::pin(reader).take(self.video_max_bytes + 1);
            let mut writer = tokio::io::BufWriter::new(file);
            let size = tokio::io::copy(&mut limited, &mut writer).await?;
            writer.flush().await?;
            if size == 0 || size > planned_bytes || size > self.video_max_bytes {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "upload length mismatch",
                ));
            }
            Ok::<u64, std::io::Error>(size)
        }
        .await;
        let byte_size = match write_result {
            Ok(size) => size,
            Err(error) => {
                let _ = tokio::fs::remove_file(&temporary).await;
                if error.kind() == std::io::ErrorKind::InvalidData {
                    return Err(MediaError::TooLarge);
                }
                return Err(MediaError::Io(error));
            }
        };
        let metadata = match self.probe_video(&temporary).await {
            Ok(metadata) => metadata,
            Err(error) => {
                let _ = tokio::fs::remove_file(&temporary).await;
                return Err(error);
            }
        };
        if let Err(error) = tokio::fs::rename(&temporary, &final_path).await {
            let _ = tokio::fs::remove_file(&temporary).await;
            return Err(MediaError::Io(error));
        }
        Ok(MediaAsset {
            id,
            access_token: random_hex_token(),
            kind: "video".to_owned(),
            original_filename: safe_filename(original_filename),
            mime_type: metadata.mime_type,
            byte_size,
            storage_key,
            width: Some(metadata.width),
            height: Some(metadata.height),
            duration_sec: Some(metadata.duration),
        })
    }

    pub fn path_for_key(&self, storage_key: &str) -> Result<PathBuf, MediaError> {
        if Path::new(storage_key).components().count() != 1
            || storage_key.contains(['/', '\\'])
            || storage_key.starts_with('.')
        {
            return Err(MediaError::UnsupportedFormat);
        }
        Ok(self.root.join(storage_key))
    }

    pub async fn delete(&self, storage_key: &str) -> Result<(), MediaError> {
        let path = self.path_for_key(storage_key)?;
        tokio::fs::remove_file(path).await?;
        Ok(())
    }

    fn upload_permit(&self) -> Result<OwnedSemaphorePermit, MediaError> {
        self.upload_slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| MediaError::Busy)
    }

    fn paths(&self, storage_key: &str) -> Result<(PathBuf, PathBuf), MediaError> {
        let final_path = self.path_for_key(storage_key)?;
        let temporary = self
            .root
            .join(format!(".upload-{}.tmp", uuid::Uuid::new_v4()));
        Ok((temporary, final_path))
    }

    async fn ensure_disk_space(&self, planned_bytes: u64) -> Result<(), MediaError> {
        let required = planned_bytes
            .checked_mul(2)
            .ok_or(MediaError::DiskInsufficient)?;
        let root = self.root.clone();
        tokio::task::spawn_blocking(move || available_space(&root))
            .await
            .map_err(|_| MediaError::DiskInsufficient)??
            .ge(&required)
            .then_some(())
            .ok_or(MediaError::DiskInsufficient)
    }

    async fn probe_video(&self, path: &Path) -> Result<VideoMetadata, MediaError> {
        let _permit = self
            .probe_slots
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| MediaError::ProbeFailed)?;
        let output = timeout(
            self.probe_timeout,
            Command::new(&self.ffprobe_path)
                .args([
                    "-v",
                    "error",
                    "-show_streams",
                    "-show_format",
                    "-of",
                    "json",
                ])
                .arg(path)
                .kill_on_drop(true)
                .output(),
        )
        .await
        .map_err(|_| MediaError::ProbeTimeout)?
        .map_err(|_| MediaError::ProbeFailed)?;
        if !output.status.success() {
            return Err(MediaError::InvalidMetadata);
        }
        let metadata: ProbeOutput =
            serde_json::from_slice(&output.stdout).map_err(|_| MediaError::InvalidMetadata)?;
        verify_video_metadata(metadata)
    }
}

#[async_trait::async_trait]
impl MediaStorage for LocalMediaStorage {
    fn path_for_key(&self, storage_key: &str) -> Result<PathBuf, MediaError> {
        LocalMediaStorage::path_for_key(self, storage_key)
    }

    async fn delete(&self, storage_key: &str) -> Result<(), MediaError> {
        LocalMediaStorage::delete(self, storage_key).await
    }
}

#[derive(Clone)]
pub struct MediaRepository {
    db: DatabaseConnection,
}

impl MediaRepository {
    pub fn new(db: DatabaseConnection) -> Self {
        Self { db }
    }

    fn statement(sql: &str, values: Vec<Value>) -> Statement {
        Statement::from_sql_and_values(DatabaseBackend::Sqlite, sql, values)
    }

    pub async fn create(&self, asset: &MediaAsset) -> Result<(), DbErr> {
        self.db.execute(Self::statement(
            "INSERT INTO media_assets (id, access_token, kind, original_filename, mime_type, byte_size, storage_key, width, height, duration_sec, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)",
            vec![
                asset.id.clone().into(), asset.access_token.clone().into(), asset.kind.clone().into(),
                asset.original_filename.clone().into(), asset.mime_type.clone().into(), (asset.byte_size as i64).into(),
                asset.storage_key.clone().into(), asset.width.map(i64::from).into(), asset.height.map(i64::from).into(),
                asset.duration_sec.into(),
            ],
        )).await?;
        Ok(())
    }

    pub async fn find_by_access_token(&self, token: &str) -> Result<Option<MediaAsset>, DbErr> {
        self.find_one("access_token = ?", token).await
    }

    pub async fn find_by_id(&self, id: &str) -> Result<Option<MediaAsset>, DbErr> {
        self.find_one("id = ?", id).await
    }

    async fn find_one(&self, predicate: &str, value: &str) -> Result<Option<MediaAsset>, DbErr> {
        let sql = format!(
            "SELECT id, access_token, kind, original_filename, mime_type, byte_size, storage_key, width, height, duration_sec FROM media_assets WHERE {predicate}"
        );
        let row = self
            .db
            .query_one(Self::statement(&sql, vec![value.to_owned().into()]))
            .await?;
        row.map(|row| {
            Ok(MediaAsset {
                id: row.try_get("", "id")?,
                access_token: row.try_get("", "access_token")?,
                kind: row.try_get("", "kind")?,
                original_filename: row.try_get("", "original_filename")?,
                mime_type: row.try_get("", "mime_type")?,
                byte_size: row.try_get::<i64>("", "byte_size")?.max(0) as u64,
                storage_key: row.try_get("", "storage_key")?,
                width: row
                    .try_get::<Option<i64>>("", "width")?
                    .map(|value| value as u32),
                height: row
                    .try_get::<Option<i64>>("", "height")?
                    .map(|value| value as u32),
                duration_sec: row.try_get("", "duration_sec")?,
            })
        })
        .transpose()
    }

    pub async fn cleanup_candidates_before(&self, cutoff: &str) -> Result<Vec<MediaAsset>, DbErr> {
        let rows = self.db.query_all(Self::statement(
            "SELECT id, access_token, kind, original_filename, mime_type, byte_size, storage_key, width, height, duration_sec FROM media_assets m WHERE COALESCE(m.expires_at, m.created_at) <= ? AND NOT EXISTS (SELECT 1 FROM post_item_media p WHERE p.media_asset_id = m.id) AND NOT EXISTS (SELECT 1 FROM recurring_stock_media r WHERE r.media_asset_id = m.id)",
            vec![cutoff.to_owned().into()],
        )).await?;
        let assets = rows
            .into_iter()
            .map(|row| {
                Ok(MediaAsset {
                    id: row.try_get("", "id")?,
                    access_token: row.try_get("", "access_token")?,
                    kind: row.try_get("", "kind")?,
                    original_filename: row.try_get("", "original_filename")?,
                    mime_type: row.try_get("", "mime_type")?,
                    byte_size: row.try_get::<i64>("", "byte_size")?.max(0) as u64,
                    storage_key: row.try_get("", "storage_key")?,
                    width: row
                        .try_get::<Option<i64>>("", "width")?
                        .map(|value| value as u32),
                    height: row
                        .try_get::<Option<i64>>("", "height")?
                        .map(|value| value as u32),
                    duration_sec: row.try_get("", "duration_sec")?,
                })
            })
            .collect::<Result<Vec<_>, DbErr>>()?;
        Ok(assets)
    }

    pub async fn delete_if_unreferenced(&self, id: &str, cutoff: &str) -> Result<bool, DbErr> {
        let result = self.db.execute(Self::statement(
            "DELETE FROM media_assets WHERE id = ? AND COALESCE(expires_at, created_at) <= ? AND NOT EXISTS (SELECT 1 FROM post_item_media WHERE media_asset_id = media_assets.id) AND NOT EXISTS (SELECT 1 FROM recurring_stock_media WHERE media_asset_id = media_assets.id)",
            vec![id.to_owned().into(), cutoff.to_owned().into()],
        )).await?;
        Ok(result.rows_affected() == 1)
    }
}

fn verify_image(bytes: &[u8]) -> Result<(&'static str, u32, u32), MediaError> {
    let format = if bytes.starts_with(b"\xFF\xD8\xFF") {
        image::ImageFormat::Jpeg
    } else if bytes.starts_with(b"\x89PNG\r\n\x1A\n") {
        image::ImageFormat::Png
    } else {
        return Err(MediaError::UnsupportedFormat);
    };
    let mut reader = image::ImageReader::with_format(std::io::Cursor::new(bytes), format);
    reader.limits(image::Limits::default());
    let (width, height) = reader
        .into_dimensions()
        .map_err(|_| MediaError::UnsupportedFormat)?;
    if !(320..=1440).contains(&width) {
        return Err(MediaError::InvalidImageDimensions);
    }
    let ratio = f64::from(width.max(height)) / f64::from(width.min(height).max(1));
    if ratio > 10.0 {
        return Err(MediaError::InvalidAspectRatio);
    }
    let _image = image::ImageReader::with_format(std::io::Cursor::new(bytes), format)
        .decode()
        .map_err(|_| MediaError::UnsupportedFormat)?;
    Ok((
        if format == image::ImageFormat::Jpeg {
            "image/jpeg"
        } else {
            "image/png"
        },
        width,
        height,
    ))
}

#[derive(Debug, Deserialize)]
struct ProbeOutput {
    streams: Vec<ProbeStream>,
    format: ProbeFormat,
}

#[derive(Debug, Deserialize)]
struct ProbeStream {
    codec_type: String,
    codec_name: String,
    #[serde(default)]
    width: Option<u32>,
    #[serde(default)]
    height: Option<u32>,
    #[serde(default)]
    pix_fmt: Option<String>,
    #[serde(default)]
    field_order: Option<String>,
    #[serde(default)]
    avg_frame_rate: Option<String>,
    #[serde(default)]
    r_frame_rate: Option<String>,
    #[serde(default)]
    bit_rate: Option<String>,
    #[serde(default)]
    sample_rate: Option<String>,
    #[serde(default)]
    channels: Option<u32>,
}

#[derive(Debug, Deserialize)]
struct ProbeFormat {
    format_name: String,
    duration: String,
    #[serde(default)]
    tags: HashMap<String, String>,
}

#[derive(Debug)]
struct VideoMetadata {
    mime_type: String,
    width: u32,
    height: u32,
    duration: f64,
}

fn verify_video_metadata(metadata: ProbeOutput) -> Result<VideoMetadata, MediaError> {
    if !metadata
        .format
        .format_name
        .split(',')
        .any(|name| matches!(name, "mov" | "mp4"))
    {
        return Err(MediaError::UnsupportedFormat);
    }
    let video = metadata
        .streams
        .iter()
        .find(|stream| stream.codec_type == "video")
        .ok_or(MediaError::InvalidMetadata)?;
    if !matches!(video.codec_name.as_str(), "h264" | "hevc")
        || video
            .field_order
            .as_deref()
            .is_some_and(|order| !matches!(order, "progressive" | "unknown"))
        || !video.pix_fmt.as_deref().is_some_and(pixel_format_is_420)
    {
        return Err(MediaError::UnsupportedFormat);
    }
    let width = video.width.ok_or(MediaError::InvalidMetadata)?;
    let height = video.height.ok_or(MediaError::InvalidMetadata)?;
    if width > 1920 {
        return Err(MediaError::InvalidImageDimensions);
    }
    let ratio = f64::from(width.max(height)) / f64::from(width.min(height).max(1));
    if !(0.01..=10.0).contains(&ratio) {
        return Err(MediaError::InvalidAspectRatio);
    }
    let fps = video
        .avg_frame_rate
        .as_deref()
        .and_then(parse_rate)
        .or_else(|| video.r_frame_rate.as_deref().and_then(parse_rate))
        .ok_or(MediaError::InvalidMetadata)?;
    if !(23.0..=60.0).contains(&fps) {
        return Err(MediaError::InvalidMetadata);
    }
    let video_bitrate = video
        .bit_rate
        .as_deref()
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or(MediaError::InvalidMetadata)?;
    if video_bitrate > 100_000_000 {
        return Err(MediaError::InvalidMetadata);
    }
    let audio = metadata
        .streams
        .iter()
        .find(|stream| stream.codec_type == "audio");
    if let Some(audio) = audio {
        let sample_rate = audio
            .sample_rate
            .as_deref()
            .and_then(|value| value.parse::<u32>().ok())
            .ok_or(MediaError::InvalidMetadata)?;
        let channels = audio.channels.ok_or(MediaError::InvalidMetadata)?;
        let audio_bitrate = audio
            .bit_rate
            .as_deref()
            .and_then(|value| value.parse::<u64>().ok())
            .ok_or(MediaError::InvalidMetadata)?;
        if audio.codec_name != "aac"
            || sample_rate > 48_000
            || sample_rate == 0
            || !(1..=2).contains(&channels)
            || !(1..=128_000).contains(&audio_bitrate)
        {
            return Err(MediaError::UnsupportedFormat);
        }
    }
    let duration = metadata
        .format
        .duration
        .parse::<f64>()
        .map_err(|_| MediaError::InvalidMetadata)?;
    if !(0.0..=300.0).contains(&duration) || duration == 0.0 {
        return Err(MediaError::InvalidMetadata);
    }
    let major_brand = metadata
        .format
        .tags
        .get("major_brand")
        .map(|brand| brand.trim().to_ascii_lowercase())
        .ok_or(MediaError::InvalidMetadata)?;
    let is_quicktime = major_brand == "qt";
    if !is_quicktime
        && !matches!(
            major_brand.as_str(),
            "isom" | "iso2" | "mp41" | "mp42" | "avc1" | "m4v"
        )
    {
        return Err(MediaError::UnsupportedFormat);
    }
    Ok(VideoMetadata {
        mime_type: if is_quicktime {
            "video/quicktime".to_owned()
        } else {
            "video/mp4".to_owned()
        },
        width,
        height,
        duration,
    })
}

fn pixel_format_is_420(format: &str) -> bool {
    matches!(
        format,
        "yuv420p"
            | "yuvj420p"
            | "yuv420p10le"
            | "yuv420p10be"
            | "yuv420p12le"
            | "yuv420p12be"
            | "p010le"
            | "p010be"
            | "p012le"
            | "p012be"
    )
}

fn parse_rate(value: &str) -> Option<f64> {
    let (numerator, denominator) = value.split_once('/')?;
    let numerator = numerator.parse::<f64>().ok()?;
    let denominator = denominator.parse::<f64>().ok()?;
    (denominator != 0.0).then_some(numerator / denominator)
}

fn random_hex_token() -> String {
    let mut bytes = [0_u8; 32];
    OsRng.fill_bytes(&mut bytes);
    let mut value = String::with_capacity(64);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(value, "{byte:02x}");
    }
    value
}

fn safe_filename(name: &str) -> String {
    let name = Path::new(name)
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("upload");
    name.chars()
        .filter(|character| !character.is_control())
        .take(255)
        .collect()
}

#[cfg(unix)]
fn available_space(path: &Path) -> Result<u64, MediaError> {
    use std::os::unix::ffi::OsStrExt;
    let path =
        CString::new(path.as_os_str().as_bytes()).map_err(|_| MediaError::DiskInsufficient)?;
    // SAFETY: `statvfs` receives a valid NUL-terminated path and a pointer to initialized writable storage.
    unsafe {
        let mut stats: libc::statvfs = std::mem::zeroed();
        if libc::statvfs(path.as_ptr(), &mut stats) != 0 {
            return Err(MediaError::DiskInsufficient);
        }
        Ok(stats.f_bavail as u64 * stats.f_frsize as u64)
    }
}

#[cfg(not(unix))]
fn available_space(_path: &Path) -> Result<u64, MediaError> {
    Err(MediaError::DiskInsufficient)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sea_orm::Database;
    use sea_orm_migration::MigratorTrait;

    use crate::migration::Migrator;

    #[test]
    fn image_inspection_rejects_webp_and_checks_dimensions() {
        assert!(matches!(
            verify_image(b"RIFFxxxxWEBP"),
            Err(MediaError::UnsupportedFormat)
        ));
        assert!(matches!(
            verify_image(b"<svg xmlns='http://www.w3.org/2000/svg'></svg>"),
            Err(MediaError::UnsupportedFormat)
        ));
        assert!(matches!(
            verify_image(b"MZ executable"),
            Err(MediaError::UnsupportedFormat)
        ));
        let mut bytes = Vec::new();
        image::DynamicImage::new_rgb8(320, 32)
            .write_to(
                &mut std::io::Cursor::new(&mut bytes),
                image::ImageFormat::Png,
            )
            .expect("encode png");
        let (mime, width, height) = verify_image(&bytes).expect("valid png");
        assert_eq!((mime, width, height), ("image/png", 320, 32));
    }

    #[test]
    fn video_probe_policy_rejects_long_duration_and_accepts_supported_streams() {
        fn supported_video() -> ProbeOutput {
            ProbeOutput {
                streams: vec![
                    ProbeStream {
                        codec_type: "video".to_owned(),
                        codec_name: "h264".to_owned(),
                        width: Some(1080),
                        height: Some(1920),
                        pix_fmt: Some("yuv420p".to_owned()),
                        field_order: Some("progressive".to_owned()),
                        avg_frame_rate: Some("30/1".to_owned()),
                        r_frame_rate: None,
                        bit_rate: Some("2000000".to_owned()),
                        sample_rate: None,
                        channels: None,
                    },
                    ProbeStream {
                        codec_type: "audio".to_owned(),
                        codec_name: "aac".to_owned(),
                        width: None,
                        height: None,
                        pix_fmt: None,
                        field_order: None,
                        avg_frame_rate: None,
                        r_frame_rate: None,
                        bit_rate: Some("128000".to_owned()),
                        sample_rate: Some("48000".to_owned()),
                        channels: Some(2),
                    },
                ],
                format: ProbeFormat {
                    format_name: "mov,mp4,m4a".to_owned(),
                    duration: "30".to_owned(),
                    tags: HashMap::from([("major_brand".to_owned(), "isom".to_owned())]),
                },
            }
        }
        assert!(verify_video_metadata(supported_video()).is_ok());

        let mut long = supported_video();
        long.format.duration = "301".to_owned();
        assert!(matches!(
            verify_video_metadata(long),
            Err(MediaError::InvalidMetadata)
        ));

        let mut unsupported_codec = supported_video();
        unsupported_codec.streams[0].codec_name = "vp9".to_owned();
        assert!(matches!(
            verify_video_metadata(unsupported_codec),
            Err(MediaError::UnsupportedFormat)
        ));

        let mut quicktime = supported_video();
        quicktime
            .format
            .tags
            .insert("major_brand".to_owned(), "qt  ".to_owned());
        assert_eq!(
            verify_video_metadata(quicktime)
                .expect("MOV accepted")
                .mime_type,
            "video/quicktime"
        );

        let mut ffprobe_unknown_order = supported_video();
        ffprobe_unknown_order.streams[0].field_order = Some("unknown".to_owned());
        ffprobe_unknown_order.streams.truncate(1);
        assert!(verify_video_metadata(ffprobe_unknown_order).is_ok());

        let mut interlaced = supported_video();
        interlaced.streams[0].field_order = Some("tt".to_owned());
        assert!(matches!(
            verify_video_metadata(interlaced),
            Err(MediaError::UnsupportedFormat)
        ));
    }

    #[tokio::test]
    async fn video_upload_rejects_file_above_configured_limit_before_writing() {
        let directory = tempfile::tempdir().expect("media directory");
        let storage = LocalMediaStorage::new(directory.path().to_path_buf(), 16, 10, 2);
        let result = storage
            .store_video(
                "sample.mp4",
                16 * 1024 * 1024 + 1,
                std::io::Cursor::new(Vec::<u8>::new()),
            )
            .await;
        assert!(matches!(result, Err(MediaError::TooLarge)));
    }

    #[tokio::test]
    async fn image_upload_is_validated_stored_with_random_token_and_persisted() {
        let directory = tempfile::tempdir().expect("media directory");
        let storage = LocalMediaStorage::new(directory.path().to_path_buf(), 200, 10, 2);
        let oversized = vec![0_u8; IMAGE_MAX_BYTES as usize + 1];
        assert!(matches!(
            storage.store_image("oversized.png", &oversized).await,
            Err(MediaError::TooLarge)
        ));
        let mut bytes = Vec::new();
        image::DynamicImage::new_rgb8(320, 32)
            .write_to(
                &mut std::io::Cursor::new(&mut bytes),
                image::ImageFormat::Jpeg,
            )
            .expect("encode jpeg");
        let asset = storage
            .store_image("../../image.jpg", &bytes)
            .await
            .expect("store image");
        assert_eq!(asset.kind, "image");
        assert_eq!(asset.mime_type, "image/jpeg");
        assert_eq!(asset.access_token.len(), 64);
        assert!(!asset.original_filename.contains('/'));
        assert!(
            storage
                .path_for_key(&asset.storage_key)
                .expect("safe path")
                .exists()
        );

        let db = Database::connect("sqlite::memory:").await.expect("sqlite");
        Migrator::up(&db, None).await.expect("migration");
        let repository = MediaRepository::new(db.clone());
        repository.create(&asset).await.expect("save asset");
        assert_eq!(
            repository
                .find_by_access_token(&asset.access_token)
                .await
                .expect("lookup")
                .expect("asset")
                .id,
            asset.id
        );
        let candidates = repository
            .cleanup_candidates_before("9999-12-31 00:00:00")
            .await
            .expect("cleanup");
        assert_eq!(candidates.len(), 1);
        storage
            .delete(&asset.storage_key)
            .await
            .expect("remove media file");
        assert!(
            repository
                .delete_if_unreferenced(&asset.id, "9999-12-31 00:00:00")
                .await
                .expect("delete row")
        );
    }
}
