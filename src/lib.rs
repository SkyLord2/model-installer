use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use resource_downloader::{
    ChunkInfo, ChunkStrategy, DownloadProgressSink, DownloadRuntimeConfig, DownloadTask,
    FileWriter, HttpDownloadClient, LocalFileWriter, ProgressDelta,
};
use serde::Deserialize;
use thiserror::Error;

/// 统一的资源类型标识。
///
/// 该枚举会一路透传到通话层事件中，确保上层能明确知道当前下载的是哪类模型。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModelResourceKind {
    Asr,
    Tts,
    Vad,
}

impl ModelResourceKind {
    /// 返回对外暴露的稳定字符串。
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Asr => "asr",
            Self::Tts => "tts",
            Self::Vad => "vad",
        }
    }
}

/// 下载与安装阶段。
///
/// 阶段名和用户方案保持一致，便于上层直接映射为统一事件。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModelDownloadPhase {
    ConfigDownloading,
    PackageDownloading,
    Validating,
    Extracting,
    Completed,
    Failed,
}

impl ModelDownloadPhase {
    /// 返回对外暴露的稳定字符串。
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ConfigDownloading => "config_downloading",
            Self::PackageDownloading => "package_downloading",
            Self::Validating => "validating",
            Self::Extracting => "extracting",
            Self::Completed => "completed",
            Self::Failed => "failed",
        }
    }
}

/// 统一下载事件。
///
/// 三个业务库不需要自己再设计一套事件格式，只要把这个事件继续上抛即可。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelDownloadEvent {
    pub resource_kind: ModelResourceKind,
    pub phase: ModelDownloadPhase,
    pub downloaded_bytes: Option<u64>,
    pub total_bytes: Option<u64>,
    pub target_dir: PathBuf,
    pub message: String,
}

/// 统一观察者类型。
pub type ModelDownloadObserver = Arc<dyn Fn(ModelDownloadEvent) + Send + Sync>;

/// 安装请求。
///
/// `package_key` 只用于区分缓存子目录，避免不同业务资源互相覆盖。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelInstallRequest {
    pub resource_kind: ModelResourceKind,
    pub download_base_url: String,
    pub download_config_path: String,
    pub target_dir: Option<String>,
    pub package_key: String,
}

/// 安装结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelInstallResult {
    pub install_root: PathBuf,
    pub manifest_path: PathBuf,
    pub downloaded_anything: bool,
}

/// 解析后的 TOML 清单。
///
/// 当前沿用仓库里已有的 `version/path/releaseDate/[[files]]` 结构。
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct ModelPackageManifest {
    pub version: String,
    pub path: String,
    #[serde(rename = "releaseDate")]
    pub release_date: Option<String>,
    #[serde(default)]
    pub files: Vec<ModelPackageFile>,
}

/// 清单中的单个下载文件。
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct ModelPackageFile {
    pub url: String,
    pub md5: String,
    pub size: Option<u64>,
}

/// `model-installer` 对外错误。
#[derive(Debug, Error)]
pub enum ModelInstallerError {
    #[error("下载配置不完整: {0}")]
    InvalidConfig(String),
    #[error("下载失败: {0}")]
    Download(String),
    #[error("TOML 清单解析失败: {0}")]
    ManifestParse(String),
    #[error("模型文件校验失败: {0}")]
    ChecksumMismatch(String),
    #[error("模型压缩包结构非法: {0}")]
    InvalidArchive(String),
    #[error("I/O 操作失败: {0}")]
    Io(String),
}

type Result<T> = std::result::Result<T, ModelInstallerError>;

/// 安装模型包。
///
/// 这里把“下载配置 -> 下载压缩包 -> MD5 校验 -> 解压安装”的通用流程收口到一个入口，
/// 业务库只负责：
/// 1. 判断自己是否缺文件；
/// 2. 提供下载参数；
/// 3. 在安装完成后把新的文件路径回填到自己的配置结构里。
pub fn install_model_package(
    request: &ModelInstallRequest,
    observer: Option<ModelDownloadObserver>,
) -> Result<ModelInstallResult> {
    validate_request(request)?;

    let target_dir = resolve_target_dir_path(request.target_dir.as_deref())?;
    let cache_dir = target_dir.join(".model-installer").join("cache");
    let staging_parent = target_dir.join(".model-installer").join("staging");
    let manifest_url = join_url(&request.download_base_url, &request.download_config_path);
    let manifest_file_name = file_name_from_path(&request.download_config_path, "manifest.toml");
    let package_cache_dir = cache_dir.join(&request.package_key);
    let manifest_path = package_cache_dir.join(&manifest_file_name);

    fs::create_dir_all(&package_cache_dir).map_err(io_error)?;
    fs::create_dir_all(&staging_parent).map_err(io_error)?;

    emit_event(
        observer.as_ref(),
        request.resource_kind,
        ModelDownloadPhase::ConfigDownloading,
        None,
        None,
        &target_dir,
        format!("开始下载模型配置: {manifest_url}"),
    );

    let manifest_text = download_text_file(
        &manifest_url,
        &manifest_path,
        observer.clone(),
        request.resource_kind,
        &target_dir,
    )?;
    let manifest: ModelPackageManifest =
        toml::from_str(&manifest_text).map_err(|error| ModelInstallerError::ManifestParse(error.to_string()))?;
    if manifest.files.is_empty() {
        let error = ModelInstallerError::ManifestParse(
            "配置文件中缺少 [[files]] 下载清单".to_string(),
        );
        emit_failure(observer.as_ref(), request.resource_kind, &target_dir, &error);
        return Err(error);
    }

    let install_root_name = archive_stem(&manifest.path)?;
    let install_root = target_dir.join(&install_root_name);
    let staging_root = staging_parent.join(format!(
        "{}-{}",
        request.package_key,
        uuid::Uuid::new_v4()
    ));
    if staging_root.exists() {
        fs::remove_dir_all(&staging_root).map_err(io_error)?;
    }
    fs::create_dir_all(&staging_root).map_err(io_error)?;

    for file in &manifest.files {
        let file_url = resolve_file_url(&request.download_base_url, &file.url);
        let archive_name = file_name_from_path(&file.url, "package.zip");
        let archive_path = package_cache_dir.join(&archive_name);

        emit_event(
            observer.as_ref(),
            request.resource_kind,
            ModelDownloadPhase::PackageDownloading,
            Some(0),
            file.size,
            &target_dir,
            format!("开始下载模型压缩包: {file_url}"),
        );

        download_binary_file(
            &file_url,
            &archive_path,
            observer.clone(),
            request.resource_kind,
            &target_dir,
            file.size,
        )?;

        emit_event(
            observer.as_ref(),
            request.resource_kind,
            ModelDownloadPhase::Validating,
            file.size,
            file.size,
            &target_dir,
            format!("开始校验压缩包 MD5: {}", archive_path.display()),
        );

        let actual_md5 = compute_md5(&archive_path)?;
        let expected_md5 = file.md5.trim().to_ascii_lowercase();
        if actual_md5 != expected_md5 {
            let _ = fs::remove_file(&archive_path);
            let error = ModelInstallerError::ChecksumMismatch(format!(
                "期望 md5={}, 实际 md5={}, 文件={}",
                expected_md5,
                actual_md5,
                archive_path.display()
            ));
            emit_failure(observer.as_ref(), request.resource_kind, &target_dir, &error);
            return Err(error);
        }

        emit_event(
            observer.as_ref(),
            request.resource_kind,
            ModelDownloadPhase::Extracting,
            file.size,
            file.size,
            &target_dir,
            format!("开始解压模型压缩包: {}", archive_path.display()),
        );
        extract_zip_to_dir(&archive_path, &staging_root)?;
    }

    let normalized_root = normalize_staging_layout(&staging_root)?;
    if install_root.exists() {
        fs::remove_dir_all(&install_root).map_err(io_error)?;
    }
    if let Some(parent) = install_root.parent() {
        fs::create_dir_all(parent).map_err(io_error)?;
    }
    fs::rename(&normalized_root, &install_root).map_err(io_error)?;
    if staging_root.exists() {
        let _ = fs::remove_dir_all(&staging_root);
    }

    emit_event(
        observer.as_ref(),
        request.resource_kind,
        ModelDownloadPhase::Completed,
        None,
        None,
        &target_dir,
        format!("模型下载与安装完成: {}", install_root.display()),
    );

    Ok(ModelInstallResult {
        install_root,
        manifest_path,
        downloaded_anything: true,
    })
}

fn validate_request(request: &ModelInstallRequest) -> Result<()> {
    if request.download_base_url.trim().is_empty() {
        return Err(ModelInstallerError::InvalidConfig(
            "download_base_url 不能为空".to_string(),
        ));
    }
    if request.download_config_path.trim().is_empty() {
        return Err(ModelInstallerError::InvalidConfig(
            "download_config_path 不能为空".to_string(),
        ));
    }
    if request.package_key.trim().is_empty() {
        return Err(ModelInstallerError::InvalidConfig(
            "package_key 不能为空".to_string(),
        ));
    }
    Ok(())
}

fn emit_failure(
    observer: Option<&ModelDownloadObserver>,
    resource_kind: ModelResourceKind,
    target_dir: &Path,
    error: &ModelInstallerError,
) {
    emit_event(
        observer,
        resource_kind,
        ModelDownloadPhase::Failed,
        None,
        None,
        target_dir,
        error.to_string(),
    );
}

fn emit_event(
    observer: Option<&ModelDownloadObserver>,
    resource_kind: ModelResourceKind,
    phase: ModelDownloadPhase,
    downloaded_bytes: Option<u64>,
    total_bytes: Option<u64>,
    target_dir: &Path,
    message: String,
) {
    if let Some(observer) = observer {
        observer(ModelDownloadEvent {
            resource_kind,
            phase,
            downloaded_bytes,
            total_bytes,
            target_dir: target_dir.to_path_buf(),
            message,
        });
    }
}

/// 解析模型目标目录。
///
/// 三个业务库在做“已安装模型回溯”时也需要沿用同一默认目录规则，
/// 因此将该函数公开出来，避免各库重复实现一套 home/ai-client 约定。
pub fn resolve_target_dir_path(raw: Option<&str>) -> Result<PathBuf> {
    if let Some(raw) = raw {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return Ok(PathBuf::from(trimmed));
        }
    }

    let home_dir = home::home_dir().ok_or_else(|| {
        ModelInstallerError::InvalidConfig("无法解析当前用户 home 目录".to_string())
    })?;
    Ok(home_dir.join(".ai-client/models"))
}

fn join_url(base: &str, suffix: &str) -> String {
    format!(
        "{}/{}",
        base.trim_end_matches('/'),
        suffix.trim_start_matches('/')
    )
}

fn resolve_file_url(base: &str, file_url: &str) -> String {
    if file_url.starts_with("http://") || file_url.starts_with("https://") {
        file_url.to_string()
    } else {
        join_url(base, file_url)
    }
}

fn file_name_from_path(path: &str, fallback: &str) -> String {
    Path::new(path)
        .file_name()
        .and_then(|name| name.to_str())
        .filter(|name| !name.trim().is_empty())
        .unwrap_or(fallback)
        .to_string()
}

fn archive_stem(path: &str) -> Result<String> {
    let file_name = Path::new(path)
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| ModelInstallerError::InvalidConfig("manifest.path 非法".to_string()))?;
    let stem = file_name.strip_suffix(".zip").unwrap_or(file_name).trim();
    if stem.is_empty() {
        return Err(ModelInstallerError::InvalidConfig(
            "manifest.path 缺少有效文件名".to_string(),
        ));
    }
    Ok(stem.to_string())
}

fn download_text_file(
    url: &str,
    target_path: &Path,
    observer: Option<ModelDownloadObserver>,
    resource_kind: ModelResourceKind,
    target_dir: &Path,
) -> Result<String> {
    download_file(
        url,
        target_path,
        observer,
        resource_kind,
        target_dir,
        ModelDownloadPhase::ConfigDownloading,
        None,
    )?;
    fs::read_to_string(target_path).map_err(io_error)
}

fn download_binary_file(
    url: &str,
    target_path: &Path,
    observer: Option<ModelDownloadObserver>,
    resource_kind: ModelResourceKind,
    target_dir: &Path,
    total_size: Option<u64>,
) -> Result<()> {
    download_file(
        url,
        target_path,
        observer,
        resource_kind,
        target_dir,
        ModelDownloadPhase::PackageDownloading,
        total_size,
    )
}

fn download_file(
    url: &str,
    target_path: &Path,
    observer: Option<ModelDownloadObserver>,
    resource_kind: ModelResourceKind,
    target_dir: &Path,
    phase: ModelDownloadPhase,
    declared_total_size: Option<u64>,
) -> Result<()> {
    if let Some(parent) = target_path.parent() {
        fs::create_dir_all(parent).map_err(io_error)?;
    }

    if target_path.exists() {
        fs::remove_file(target_path).map_err(io_error)?;
    }

    let temp_path = temporary_path_for(target_path);
    if temp_path.exists() {
        fs::remove_file(&temp_path).map_err(io_error)?;
    }

    let created_at = current_unix_timestamp();
    let mut task = DownloadTask::new(
        format!("model-installer-{}", uuid::Uuid::new_v4()),
        url,
        target_path,
        &temp_path,
        target_path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("download.bin"),
        declared_total_size,
        true,
        created_at,
    );
    let writer: Arc<dyn FileWriter> =
        Arc::new(LocalFileWriter::new(temp_path.clone(), target_path.to_path_buf()));
    let client = HttpDownloadClient::new();
    let runtime = tokio::runtime::Runtime::new()
        .map_err(|error| ModelInstallerError::Download(error.to_string()))?;
    // 模型下载事件需要稳定映射为“整个文件”的总体进度，因此这里固定使用单分片策略，
    // 避免多分片场景下 `chunk.downloaded_bytes/chunk.len()` 只能代表某个分片而不是整包进度。
    let config = DownloadRuntimeConfig {
        chunk_strategy: ChunkStrategy {
            preferred_chunk_size: u64::MAX / 2,
            min_chunk_size: u64::MAX / 2,
            max_chunks: 1,
        },
        ..DownloadRuntimeConfig::default()
    };
    let progress_sink = observer.clone().map(|observer| {
        Arc::new(InstallerProgressSink {
            observer,
            target_dir: target_dir.to_path_buf(),
            resource_kind,
            phase,
        }) as Arc<dyn DownloadProgressSink>
    });

    let result = runtime.block_on(async {
        client
            .ensure_task_downloading(&mut task)
            .map_err(download_error)?;
        client
            .prepare_task(&mut task, &config)
            .await
            .map_err(download_error)?;
        client
            .execute_prepared_task(&mut task, &config, writer, progress_sink)
            .await
            .map_err(download_error)
    });

    if let Err(error) = result {
        let _ = fs::remove_file(target_path);
        let _ = fs::remove_file(temp_path);
        emit_failure(observer.as_ref(), resource_kind, target_dir, &error);
        return Err(error);
    }

    Ok(())
}

fn temporary_path_for(target_path: &Path) -> PathBuf {
    match target_path.extension().and_then(|ext| ext.to_str()) {
        Some(ext) if !ext.is_empty() => target_path.with_extension(format!("{ext}.part")),
        _ => target_path.with_extension("part"),
    }
}

fn compute_md5(path: &Path) -> Result<String> {
    let mut file = File::open(path).map_err(io_error)?;
    let mut buffer = Vec::new();
    file.read_to_end(&mut buffer).map_err(io_error)?;
    Ok(format!("{:x}", md5::compute(buffer)))
}

fn extract_zip_to_dir(archive_path: &Path, target_dir: &Path) -> Result<()> {
    let file = File::open(archive_path).map_err(io_error)?;
    let mut archive =
        zip::ZipArchive::new(file).map_err(|error| ModelInstallerError::InvalidArchive(error.to_string()))?;

    for index in 0..archive.len() {
        let mut entry = archive
            .by_index(index)
            .map_err(|error| ModelInstallerError::InvalidArchive(error.to_string()))?;
        let enclosed = entry
            .enclosed_name()
            .ok_or_else(|| {
                ModelInstallerError::InvalidArchive(format!(
                    "压缩包包含越界路径: {}",
                    entry.name()
                ))
            })?
            .to_path_buf();
        ensure_safe_relative_path(&enclosed)?;
        let output_path = target_dir.join(&enclosed);

        if entry.is_dir() {
            fs::create_dir_all(&output_path).map_err(io_error)?;
            continue;
        }

        if let Some(parent) = output_path.parent() {
            fs::create_dir_all(parent).map_err(io_error)?;
        }

        let mut output = File::create(&output_path).map_err(io_error)?;
        io::copy(&mut entry, &mut output).map_err(io_error)?;

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            if let Some(mode) = entry.unix_mode() {
                fs::set_permissions(&output_path, fs::Permissions::from_mode(mode))
                    .map_err(io_error)?;
            }
        }
    }

    Ok(())
}

fn ensure_safe_relative_path(path: &Path) -> Result<()> {
    for component in path.components() {
        match component {
            Component::Prefix(_) | Component::RootDir | Component::ParentDir => {
                return Err(ModelInstallerError::InvalidArchive(format!(
                    "压缩包路径不安全: {}",
                    path.display()
                )));
            }
            Component::CurDir | Component::Normal(_) => {}
        }
    }
    Ok(())
}

fn normalize_staging_layout(staging_root: &Path) -> Result<PathBuf> {
    let entries = read_visible_entries(staging_root)?;
    if entries.is_empty() {
        return Err(ModelInstallerError::InvalidArchive(
            "压缩包解压后为空目录".to_string(),
        ));
    }

    if entries.len() == 1 && entries[0].is_dir() {
        return Ok(entries[0].clone());
    }

    Ok(staging_root.to_path_buf())
}

fn read_visible_entries(root: &Path) -> Result<Vec<PathBuf>> {
    let mut entries = Vec::new();
    for entry in fs::read_dir(root).map_err(io_error)? {
        let entry = entry.map_err(io_error)?;
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if name == "." || name == ".." {
            continue;
        }
        entries.push(path);
    }
    entries.sort();
    Ok(entries)
}

fn current_unix_timestamp() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or(0)
}

fn io_error(error: io::Error) -> ModelInstallerError {
    ModelInstallerError::Io(error.to_string())
}

fn download_error(error: resource_downloader::DownloaderError) -> ModelInstallerError {
    ModelInstallerError::Download(error.to_string())
}

/// 下载进度桥接器。
///
/// `resource-downloader` 上报的是分片增量，我们在这里汇总成用户需要的“当前文件已下载多少”语义。
struct InstallerProgressSink {
    observer: ModelDownloadObserver,
    target_dir: PathBuf,
    resource_kind: ModelResourceKind,
    phase: ModelDownloadPhase,
}

impl DownloadProgressSink for InstallerProgressSink {
    fn on_chunk_progress(
        &self,
        _task_id: &str,
        chunk: &ChunkInfo,
        delta: ProgressDelta,
    ) -> resource_downloader::Result<()> {
        let total_bytes = Some(chunk.len());
        let downloaded_bytes = Some(chunk.downloaded_bytes);
        (self.observer)(ModelDownloadEvent {
            resource_kind: self.resource_kind,
            phase: self.phase,
            downloaded_bytes,
            total_bytes,
            target_dir: self.target_dir.clone(),
            message: format!(
                "下载进度更新: chunk={}, delta_bytes={}, downloaded={}/{}",
                chunk.index,
                delta.delta_bytes,
                chunk.downloaded_bytes,
                chunk.len()
            ),
        });
        Ok(())
    }
}
