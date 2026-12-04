# 模型工件目录规范（Colab 训练 <-> Rust 实盘唯一契约）

本目录是 Google Colab（Python 训练端）与 Rust 执行引擎之间的唯一只读交付界面。

## 标准目录结构

```text
artifacts/
└── models/
    └── <model_id>/
        └── <version>/              # 例如 v20261204_01（严格语义化或时间戳版本号）
            ├── model.onnx          # 锁定 opset 与输入输出 shape/dtype 的 ONNX 模型
            ├── manifest.json       # 元数据、特征列表、特征代码哈希、Warmup 与阈值配置
            └── golden_vectors.json # 至少 100 组真实样本输入及期望输出（误差容忍 <= 1e-6）
```

## Colab Google Drive 同步约定

1. 在 Google Drive 中建立镜像目录，例如 `MyDrive/binance-quant-artifacts/models/`。
2. Colab 训练、Purged Walk-Forward CV 验证通过后，调用 `bquant_research.artifact_contract` 校验并导出完整目录至 Drive。
3. 本地或实盘节点仅通过只读拉取（如 `rclone sync` / Drive 桌面同步）将已签核的 `<version>/` 目录同步至本目录，严禁在运行中覆盖正在使用的版本目录（采用不可变版本切换）。
4. Rust 引擎加载任意新版本前，自动执行 `golden_vectors.json` 全量回归校验，误差超阈直接拒绝启动。
