//! 模型工件契约（Colab Python 训练侧 <-> Rust 实盘推理侧唯一交付协议）。

use serde::{Deserialize, Serialize};

use crate::error::CoreError;

/// 当前支持的工件契约主版本号。
pub const ARTIFACT_SCHEMA_VERSION: u32 = 1;

/// 允许放行的最大 Golden Parity 误差上限（防止配置误设为过宽松阈值）。
const MAX_ALLOWED_TOLERANCE: f64 = 1e-4;

/// 模型工件清单（对应 `artifacts/models/<model_id>/<version>/manifest.json`）。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ArtifactManifest {
    /// 契约版本号（必须等于 `ARTIFACT_SCHEMA_VERSION`）。
    pub schema_version: u32,
    /// 模型逻辑标识。
    pub model_id: String,
    /// 不可变工件版本号（如 `v20261204_01`）。
    pub version: String,
    /// 目标市场标识（固定如 `binance_usdtm_perp`）。
    pub market: String,
    /// Rust `crates/features` 特征定义哈希，防训练与实盘特征漂移。
    pub feature_schema_hash: String,
    /// 有序输入特征名列表。
    pub feature_names: Vec<String>,
    /// 模型生效前所需最少 Warmup 样本步数。
    pub warmup_steps: usize,
    /// ONNX 输入张量维度（末维须与 `feature_names.len()` 一致）。
    pub input_shape: Vec<usize>,
    /// ONNX 输出张量维度。
    pub output_shape: Vec<usize>,
    /// Golden Parity 校验最大绝对误差阈值（默认 `1e-6`）。
    pub max_abs_error: f64,
    /// 工件导出 UTC 时间（ISO-8601 字符串）。
    pub created_at_utc: String,
}

impl ArtifactManifest {
    /// 严格校验 Manifest 完整性，不合法直接拒绝加载模型。
    pub fn validate(&self) -> Result<(), CoreError> {
        // 1. 校验契约主版本是否匹配。
        if self.schema_version != ARTIFACT_SCHEMA_VERSION {
            return Err(CoreError::InvalidManifest(format!(
                "不支持的 schema_version: {}，期望 {}",
                self.schema_version, ARTIFACT_SCHEMA_VERSION
            )));
        }

        // 2. 校验基础元信息非空。
        if self.model_id.trim().is_empty()
            || self.version.trim().is_empty()
            || self.market.trim().is_empty()
            || self.feature_schema_hash.trim().is_empty()
            || self.created_at_utc.trim().is_empty()
        {
            return Err(CoreError::InvalidManifest(
                "model_id/version/market/feature_schema_hash/created_at_utc 均不可为空".to_owned(),
            ));
        }

        // 3. 校验特征列表与输入张量末维完全对齐，防止静默维度错位。
        if self.feature_names.is_empty() {
            return Err(CoreError::InvalidManifest(
                "feature_names 不可为空".to_owned(),
            ));
        }
        let Some(&last_input_dim) = self.input_shape.last() else {
            return Err(CoreError::InvalidManifest(
                "input_shape 不可为空".to_owned(),
            ));
        };
        if last_input_dim != self.feature_names.len() {
            return Err(CoreError::InvalidManifest(format!(
                "input_shape 末维 ({last_input_dim}) 与 feature_names 数量 ({}) 不一致",
                self.feature_names.len()
            )));
        }
        if self.output_shape.is_empty() || self.output_shape.contains(&0) {
            return Err(CoreError::InvalidManifest(
                "output_shape 不可为空且每维必须大于 0".to_owned(),
            ));
        }

        // 4. 校验容差阈值有限且严格处于安全区间 (0, 1e-4]。
        if !self.max_abs_error.is_finite()
            || self.max_abs_error <= 0.0
            || self.max_abs_error > MAX_ALLOWED_TOLERANCE
        {
            return Err(CoreError::InvalidManifest(format!(
                "max_abs_error ({}) 必须位于 (0, {MAX_ALLOWED_TOLERANCE}] 区间",
                self.max_abs_error
            )));
        }

        Ok(())
    }

    /// 对比 Rust 侧推理输出与 Colab 导出的期望输出，拦截 `NaN/Inf` 与超差偏移。
    pub fn verify_outputs(&self, actual: &[f32], expected: &[f32]) -> Result<f64, CoreError> {
        // 1. 先检查输出维度一致。
        if actual.len() != expected.len() {
            return Err(CoreError::GoldenParityMismatch(format!(
                "输出长度不一致: actual={}, expected={}",
                actual.len(),
                expected.len()
            )));
        }

        // 2. 逐元素拦截非有限数并记录最大绝对误差。
        let mut max_diff = 0.0_f64;
        for (idx, (&a, &e)) in actual.iter().zip(expected.iter()).enumerate() {
            if !a.is_finite() || !e.is_finite() {
                return Err(CoreError::GoldenParityMismatch(format!(
                    "第 {idx} 维出现 NaN 或 Inf: actual={a}, expected={e}"
                )));
            }
            let diff = (f64::from(a) - f64::from(e)).abs();
            if diff > max_diff {
                max_diff = diff;
            }
        }

        // 3. 误差超过 Manifest 承诺阈值则拒绝模型上线。
        if max_diff > self.max_abs_error {
            return Err(CoreError::GoldenParityMismatch(format!(
                "最大绝对误差 {max_diff:.3e} 超过允许阈值 {:.3e}",
                self.max_abs_error
            )));
        }

        Ok(max_diff)
    }
}

/// 单条 Golden 回归测试向量（用于验证 Python 训练与 Rust 推理完全一致）。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GoldenVector {
    /// 展平后的输入特征向量。
    pub inputs: Vec<f32>,
    /// Colab 侧导出的期望输出向量。
    pub expected_outputs: Vec<f32>,
}

/// Golden 测试向量集合（对应 `golden_vectors.json`）。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GoldenVectorSet {
    /// 关联模型逻辑标识。
    pub model_id: String,
    /// 关联版本号。
    pub version: String,
    /// 测试样本列表。
    pub vectors: Vec<GoldenVector>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_manifest() -> ArtifactManifest {
        ArtifactManifest {
            schema_version: ARTIFACT_SCHEMA_VERSION,
            model_id: "usdtm_microstructure_alpha".to_owned(),
            version: "v20261204_01".to_owned(),
            market: "binance_usdtm_perp".to_owned(),
            feature_schema_hash: "sha256:abc123".to_owned(),
            feature_names: vec![
                "obi_l1".to_owned(),
                "obi_l5".to_owned(),
                "microprice_bps".to_owned(),
            ],
            warmup_steps: 20,
            input_shape: vec![1, 3],
            output_shape: vec![1, 1],
            max_abs_error: 1e-6,
            created_at_utc: "2026-12-04T08:00:00Z".to_owned(),
        }
    }

    #[test]
    fn valid_manifest_passes_and_verifies_outputs() {
        let manifest = sample_manifest();
        assert!(manifest.validate().is_ok());

        let diff = manifest
            .verify_outputs(&[0.123_456_7], &[0.123_456_5])
            .unwrap();
        assert!(diff <= 1e-6);
    }

    #[test]
    fn verify_outputs_rejects_nan_and_drift() {
        let manifest = sample_manifest();

        assert!(matches!(
            manifest.verify_outputs(&[f32::NAN], &[0.1]),
            Err(CoreError::GoldenParityMismatch(_))
        ));
        assert!(matches!(
            manifest.verify_outputs(&[0.2], &[0.1]),
            Err(CoreError::GoldenParityMismatch(_))
        ));
    }

    #[test]
    fn validate_rejects_input_shape_mismatch() {
        let mut manifest = sample_manifest();
        manifest.input_shape = vec![1, 4];
        assert!(matches!(
            manifest.validate(),
            Err(CoreError::InvalidManifest(_))
        ));
    }
}
