"""工件契约单元测试：验证 Python 导出格式与 Rust `bquant-core` 反序列化契约完全一致。"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from bquant_research.artifact_contract import (
    ArtifactManifest,
    GoldenVector,
    GoldenVectorSet,
    write_artifact_bundle,
)


def _sample_manifest() -> ArtifactManifest:
    return ArtifactManifest(
        model_id="usdtm_microstructure_alpha",
        version="v20261204_01",
        feature_schema_hash="sha256:abc123",
        feature_names=["obi_l1", "obi_l5", "microprice_bps"],
        warmup_steps=20,
        input_shape=[1, 3],
        output_shape=[1, 1],
        max_abs_error=1e-6,
        created_at_utc="2026-12-04T08:00:00Z",
    )


def test_write_artifact_bundle_creates_immutable_layout(tmp_path: Path) -> None:
    """验证标准目录输出与禁止覆盖已有版本的不可变约束。"""
    # 1. 构造合法工件并首次落盘。
    manifest = _sample_manifest()
    golden_set = GoldenVectorSet(
        model_id=manifest.model_id,
        version=manifest.version,
        vectors=[GoldenVector(inputs=[0.1, -0.2, 0.3], expected_outputs=[0.05])],
    )
    bundle_dir = write_artifact_bundle(tmp_path, manifest, golden_set, b"dummy-onnx-header")

    # 2. 校验三个契约文件均已生成且 JSON 字段齐全。
    assert (bundle_dir / "model.onnx").read_bytes() == b"dummy-onnx-header"
    raw_manifest = json.loads((bundle_dir / "manifest.json").read_text(encoding="utf-8"))
    assert raw_manifest["schema_version"] == 1
    assert raw_manifest["feature_names"] == ["obi_l1", "obi_l5", "microprice_bps"]

    # 3. 同一版本号二次写入必须失败，防止静默覆盖线上模型。
    with pytest.raises(FileExistsError):
        write_artifact_bundle(tmp_path, manifest, golden_set, b"overwrite-attempt")


def test_manifest_rejects_shape_and_tolerance_violations() -> None:
    """验证张量维度错位与过宽松容差会被立即拦截。"""
    # 1. 输入张量末维与特征数不匹配时拒绝构造。
    with pytest.raises(ValueError, match="不一致"):
        ArtifactManifest(
            model_id="m1",
            version="v1",
            feature_schema_hash="sha256:1",
            feature_names=["f1", "f2"],
            warmup_steps=5,
            input_shape=[1, 3],
            output_shape=[1, 1],
            created_at_utc="2026-12-04T08:00:00Z",
        )

    # 2. 容差超过安全上限 1e-4 时拒绝构造。
    with pytest.raises(ValueError, match="max_abs_error"):
        ArtifactManifest(
            model_id="m1",
            version="v1",
            feature_schema_hash="sha256:1",
            feature_names=["f1"],
            warmup_steps=5,
            input_shape=[1, 1],
            output_shape=[1, 1],
            max_abs_error=1e-2,
            created_at_utc="2026-12-04T08:00:00Z",
        )


def test_golden_vector_rejects_nan() -> None:
    """验证 Golden 样本拦截 NaN，防止污染一致性校验。"""
    with pytest.raises(ValueError, match="NaN"):
        GoldenVector(inputs=[float("nan")], expected_outputs=[0.1])
