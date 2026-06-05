# model-installer

`model-installer` 是一个给本地模型库共用的下载与安装基础组件。它负责把“下载清单解析 -> 压缩包下载 -> 校验 -> 解压 -> 安装目录落盘”收口成统一流程。

当前 `hybrid-asr`、`hybrid-tts` 和 `vad-detector` 都通过它完成本地模型自动下载。

## 1. 当前能力

- 统一资源类型：`ModelResourceKind`
- 统一下载阶段：`ModelDownloadPhase`
- 统一下载事件：`ModelDownloadEvent`
- 统一安装请求：`ModelInstallRequest`
- 统一安装结果：`ModelInstallResult`
- 默认安装目录解析：`resolve_target_dir_path()`
- 压缩包下载、MD5 校验、解压和安装

## 2. 安装

```toml
[dependencies]
model-installer = { path = "../model-installer" }
```

## 3. 核心类型

### 3.1 `ModelResourceKind`

当前内置三类资源：

- `Asr`
- `Tts`
- `Vad`

它们会透传到下载事件中，方便上层统一分辨当前下载的是哪类模型。

### 3.2 `ModelDownloadPhase`

统一下载阶段包括：

- `ConfigDownloading`
- `PackageDownloading`
- `Validating`
- `Extracting`
- `Completed`
- `Failed`

### 3.3 `ModelDownloadEvent`

```rust
pub struct ModelDownloadEvent {
    pub resource_kind: ModelResourceKind,
    pub phase: ModelDownloadPhase,
    pub downloaded_bytes: Option<u64>,
    pub total_bytes: Option<u64>,
    pub target_dir: PathBuf,
    pub message: String,
}
```

它适合被上层直接映射为业务事件流。

### 3.4 `ModelInstallRequest`

```rust
pub struct ModelInstallRequest {
    pub resource_kind: ModelResourceKind,
    pub download_base_url: String,
    pub download_config_path: String,
    pub target_dir: Option<String>,
    pub package_key: String,
}
```

字段说明：

- `resource_kind`：资源类型
- `download_base_url`：下载基础地址
- `download_config_path`：清单 TOML 路径
- `target_dir`：安装目标目录
- `package_key`：缓存子目录隔离键，避免不同业务资源互相覆盖

### 3.5 `ModelInstallResult`

```rust
pub struct ModelInstallResult {
    pub install_root: PathBuf,
    pub manifest_path: PathBuf,
    pub downloaded_anything: bool,
}
```

## 4. 默认安装目录

如果 `target_dir` 为空，`model-installer` 会使用：

```text
~/.ai-client/models
```

对外解析函数：

```rust
pub fn resolve_target_dir_path(raw: Option<&str>) -> Result<PathBuf>
```

上层库如果只想共享统一默认规则，也可以单独调用这个函数。

## 5. 安装流程

统一安装流程是：

1. 校验 `download_base_url`、`download_config_path`、`package_key`
2. 解析目标目录
3. 下载清单 TOML
4. 解析 `version/path/releaseDate/[[files]]`
5. 下载压缩包
6. 计算并校验 MD5
7. 解压到 staging 目录
8. 规范化解压目录结构
9. 原子替换到最终安装根目录
10. 发出 `Completed` 事件

如果任一步失败，会发出 `Failed` 事件并返回结构化错误。

## 6. 基本用法

```rust
use model_installer::{
    ModelInstallRequest, ModelResourceKind, install_model_package,
};

fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let result = install_model_package(
        &ModelInstallRequest {
            resource_kind: ModelResourceKind::Vad,
            download_base_url: "http://123.56.87.24".to_string(),
            download_config_path: "models/silero_vad.toml".to_string(),
            target_dir: None,
            package_key: "vad-detector".to_string(),
        },
        None,
    )?;

    println!("install_root={}", result.install_root.display());
    println!("downloaded_anything={}", result.downloaded_anything);
    Ok(())
}
```

## 7. 监听下载事件

```rust
use model_installer::{
    ModelDownloadEvent, ModelDownloadObserver, ModelInstallRequest, ModelResourceKind,
    install_model_package,
};
use std::sync::Arc;

fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let observer: ModelDownloadObserver = Arc::new(|event: ModelDownloadEvent| {
        println!(
            "resource={} phase={} target_dir={}",
            event.resource_kind.as_str(),
            event.phase.as_str(),
            event.target_dir.display()
        );
    });

    let _ = install_model_package(
        &ModelInstallRequest {
            resource_kind: ModelResourceKind::Tts,
            download_base_url: "http://123.56.87.24".to_string(),
            download_config_path: "models/vits-melo-tts-zh_en.toml".to_string(),
            target_dir: None,
            package_key: "hybrid-tts".to_string(),
        },
        Some(observer),
    )?;

    Ok(())
}
```

## 8. 清单格式

当前沿用仓库内已有的 TOML 结构：

```toml
version = "1.0.0"
path = "silero_vad.zip"
releaseDate = "2026-05-20T07:24:24.956Z"

[[files]]
url = "http://123.56.87.24/models/silero_vad.zip"
md5 = "4ccb0346165a342850fa0ba063385e7b"
size = 2446684
```

说明：

- `path` 用来推导最终安装根目录名
- `[[files]]` 允许未来扩展成多文件下载
- `url` 可以是绝对 URL，也可以是相对路径

## 9. 错误语义

对外错误类型是 `ModelInstallerError`，当前主要包括：

- `InvalidConfig`
- `Download`
- `ManifestParse`
- `ChecksumMismatch`
- `InvalidArchive`
- `Io`

这几个错误都适合被上层库重新包装成业务错误码。

## 10. 与上层库的职责边界

- `model-installer`：只负责安装，不关心模型怎么被业务使用
- `hybrid-asr`：决定 ASR 需要哪些文件，并在安装后回填真实路径
- `hybrid-tts`：决定本地 TTS 目录结构是否完整，并在安装后回填真实目录
- `vad-detector`：决定独立 VAD 是否已经安装，并在安装后回填真实模型路径

## 11. 测试与验证

```bash
cargo check --manifest-path crates/model-installer/Cargo.toml
cargo test --manifest-path crates/model-installer/Cargo.toml
```
