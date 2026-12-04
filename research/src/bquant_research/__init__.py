"""Binance USDT-M 永续合约研究与 Colab 模型工件导出包。"""

from bquant_research.artifact_contract import (
    ARTIFACT_SCHEMA_VERSION,
    ArtifactManifest,
    GoldenVector,
    GoldenVectorSet,
    write_artifact_bundle,
)

__all__ = [
    "ARTIFACT_SCHEMA_VERSION",
    "ArtifactManifest",
    "GoldenVector",
    "GoldenVectorSet",
    "write_artifact_bundle",
]
