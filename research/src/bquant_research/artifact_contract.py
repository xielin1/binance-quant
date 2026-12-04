"""模型工件契约定义与不可变落盘校验（与 Rust `crates/core/src/artifact.rs` 严格 1:1 对齐）。"""

from __future__ import annotations

import math
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field, model_validator

# 契约主版本号，须与 Rust `ARTIFACT_SCHEMA_VERSION` 保持一致。
ARTIFACT_SCHEMA_VERSION = 1
# 允许的最大 Golden Parity 误差上限，防止误配宽松容差。
MAX_ALLOWED_TOLERANCE = 1e-4


class ArtifactManifest(BaseModel):
    """对应 `artifacts/models/<model_id>/<version>/manifest.json`。"""

    model_config = ConfigDict(extra="forbid")

    schema_version: int = Field(default=ARTIFACT_SCHEMA_VERSION)
    model_id: str
    version: str
    market: str = "binance_usdtm_perp"
    feature_schema_hash: str
    feature_names: list[str]
    warmup_steps: int = Field(ge=0)
    input_shape: list[int]
    output_shape: list[int]
    max_abs_error: float = 1e-6
    created_at_utc: str

    @model_validator(mode="after")
    def validate_contract(self) -> ArtifactManifest:
        """执行与 Rust 端一致的严格契约校验。"""
        # 1. 校验契约主版本号。
        if self.schema_version != ARTIFACT_SCHEMA_VERSION:
            raise ValueError(
                f"不支持的 schema_version: {self.schema_version}，期望 {ARTIFACT_SCHEMA_VERSION}"
            )

        # 2. 校验基础元信息非空白。
        required_texts = (
            self.model_id,
            self.version,
            self.market,
            self.feature_schema_hash,
            self.created_at_utc,
        )
        if any(not text.strip() for text in required_texts):
            raise ValueError(
                "model_id/version/market/feature_schema_hash/created_at_utc 均不可为空"
            )

        # 3. 校验特征列表与输入张量末维一致、输出维度均大于零。
        if not self.feature_names:
            raise ValueError("feature_names 不可为空")
        if not self.input_shape or any(dim <= 0 for dim in self.input_shape):
            raise ValueError("input_shape 不可为空且每维必须大于 0")
        if self.input_shape[-1] != len(self.feature_names):
            raise ValueError(
                f"input_shape 末维 ({self.input_shape[-1]}) "
                f"与 feature_names 数量 ({len(self.feature_names)}) 不一致"
            )
        if not self.output_shape or any(dim <= 0 for dim in self.output_shape):
            raise ValueError("output_shape 不可为空且每维必须大于 0")

        # 4. 校验容差阈值有限且在安全区间 (0, 1e-4]。
        if not math.isfinite(self.max_abs_error) or not (
            0.0 < self.max_abs_error <= MAX_ALLOWED_TOLERANCE
        ):
            raise ValueError(
                f"max_abs_error ({self.max_abs_error}) 必须位于 (0, {MAX_ALLOWED_TOLERANCE}] 区间"
            )

        return self


class GoldenVector(BaseModel):
    """单条 Golden Parity 回归样本。"""

    model_config = ConfigDict(extra="forbid")

    inputs: list[float]
    expected_outputs: list[float]

    @model_validator(mode="after")
    def validate_finite(self) -> GoldenVector:
        """拦截输入与期望输出中的 NaN / Inf。"""
        # 1. 确保样本向量非空。
        if not self.inputs or not self.expected_outputs:
            raise ValueError("GoldenVector 的 inputs 与 expected_outputs 均不可为空")

        # 2. 拒绝任何非有限浮点数，防止污染线上门禁。
        if any(not math.isfinite(val) for val in self.inputs):
            raise ValueError("GoldenVector.inputs 包含 NaN 或 Inf")
        if any(not math.isfinite(val) for val in self.expected_outputs):
            raise ValueError("GoldenVector.expected_outputs 包含 NaN 或 Inf")

        return self


class GoldenVectorSet(BaseModel):
    """对应 `artifacts/models/<model_id>/<version>/golden_vectors.json`。"""

    model_config = ConfigDict(extra="forbid")

    model_id: str
    version: str
    vectors: list[GoldenVector]

    @model_validator(mode="after")
    def validate_non_empty(self) -> GoldenVectorSet:
        """确保至少包含一条回归校验样本。"""
        # 1. 拒绝空向量集，避免跳过推理一致性门禁。
        if not self.vectors:
            raise ValueError("GoldenVectorSet.vectors 不可为空")
        return self


def write_artifact_bundle(
    artifacts_root: Path,
    manifest: ArtifactManifest,
    golden_set: GoldenVectorSet,
    onnx_bytes: bytes,
) -> Path:
    """将版本化模型工件不可变地写入 `artifacts/models/<model_id>/<version>/`。"""
    # 1. 校验 manifest 与 golden_set 的版本标识一致且模型字节非空。
    if manifest.model_id != golden_set.model_id or manifest.version != golden_set.version:
        raise ValueError("manifest 与 golden_set 的 model_id 或 version 不一致")
    if not onnx_bytes:
        raise ValueError("onnx_bytes 不可为空")

    # 2. 校验每条 Golden 样本维度与 manifest 声明一致。
    expected_in_len = math.prod(manifest.input_shape)
    expected_out_len = math.prod(manifest.output_shape)
    for idx, vec in enumerate(golden_set.vectors):
        if len(vec.inputs) != expected_in_len:
            raise ValueError(
                f"第 {idx} 条样本输入长度 ({len(vec.inputs)}) 与 input_shape 乘积 "
                f"({expected_in_len}) 不一致"
            )
        if len(vec.expected_outputs) != expected_out_len:
            raise ValueError(
                f"第 {idx} 条样本输出长度 ({len(vec.expected_outputs)}) 与 output_shape 乘积 "
                f"({expected_out_len}) 不一致"
            )

    # 3. 严格禁止覆盖已有版本目录，保证工件不可变。
    target_dir = artifacts_root / "models" / manifest.model_id / manifest.version
    target_dir.mkdir(parents=True, exist_ok=False)

    # 4. 顺序写出模型字节、manifest 与 golden 向量集。
    (target_dir / "model.onnx").write_bytes(onnx_bytes)
    (target_dir / "manifest.json").write_text(
        manifest.model_dump_json(indent=2) + "\n", encoding="utf-8"
    )
    (target_dir / "golden_vectors.json").write_text(
        golden_set.model_dump_json(indent=2) + "\n", encoding="utf-8"
    )
    return target_dir
