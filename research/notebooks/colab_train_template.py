"""Google Colab 训练与工件导出启动模板（M2 接入 Rust/PyO3 特征与真实 ONNX 模型）。

使用方式：
1. 在 Google Colab 挂载 Google Drive，将本仓库同步至 Colab 工作区或从 Drive 读取。
2. 安装研究与 Colab 依赖：`pip install -e "./research[colab]"`。
3. 在完成 Purged Walk-Forward CV 与含成本回测评估后，调用 `export_to_drive_artifacts` 导出。
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

from bquant_research.artifact_contract import (
    ArtifactManifest,
    GoldenVector,
    GoldenVectorSet,
    write_artifact_bundle,
)


def default_colab_artifacts_root() -> Path:
    """返回 Google Drive 挂载后的标准工件根目录路径。"""
    # 1. 默认指向 Google Drive 固定同步目录，避免散落在临时容器磁盘中丢失。
    return Path("/content/drive/MyDrive/binance-quant-artifacts")


def export_to_drive_artifacts(
    *,
    artifacts_root: Path,
    model_id: str,
    version: str,
    feature_schema_hash: str,
    feature_names: list[str],
    warmup_steps: int,
    input_shape: list[int],
    output_shape: list[int],
    golden_vectors: list[GoldenVector],
    onnx_bytes: bytes,
) -> Path:
    """将 Colab 训练完成的模型按强契约导出到指定目录。"""
    # 1. 组装并校验 ArtifactManifest 与 GoldenVectorSet。
    manifest = ArtifactManifest(
        model_id=model_id,
        version=version,
        feature_schema_hash=feature_schema_hash,
        feature_names=feature_names,
        warmup_steps=warmup_steps,
        input_shape=input_shape,
        output_shape=output_shape,
        created_at_utc=datetime.now(UTC).isoformat().replace("+00:00", "Z"),
    )
    golden_set = GoldenVectorSet(
        model_id=model_id,
        version=version,
        vectors=golden_vectors,
    )

    # 2. 不可变落盘，若版本号已存在将直接抛出 FileExistsError。
    return write_artifact_bundle(artifacts_root, manifest, golden_set, onnx_bytes)
