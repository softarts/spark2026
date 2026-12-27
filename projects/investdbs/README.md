# investdbs：DBS 行情练手项目

用 DBS（SGX: D05）的公开日线数据练习 Spark 和 Delta Lake。

| 内容 | 位置 |
|---|---|
| 下载 DBS 日线并验证 Delta Lake | [notebooks/05_dbs_delta.ipynb](../../notebooks/05_dbs_delta.ipynb)（JupyterLab 中为 `work/examples/notebooks/`，手动运行） |
| 原 investdbs 的分析文档（2026-12-27 副本） | `analysis/`：回测报告和图表；交接文档和第三方文章只留在本地（仓库是公开的） |
| 预警 Notebook 方案（未实现） | [docs/alert_notebook_proposal.md](docs/alert_notebook_proposal.md) |

回测代码没有复制过来，仍在 `~/work/investdbs`。

## Notebook 做什么

1. 用 yfinance 下载全量日线，存到 `s3a://spark-data/users/<用户名>/investdbs/eod`（Parquet）。
2. 场景 A：覆盖写还没完成时读表，对比裸 Parquet 和 Delta。
3. 用 `DESCRIBE HISTORY` 和 `versionAsOf` 读 Delta 的旧版本。

yfinance 和 Delta 4.5.0 在 Notebook 里安装和加载，不在运行时镜像中。

## 实测（2026-12-27，Local Mode）

下载 6831 行，2000-01-03 至 2026-12-24。

| 覆盖写期间读表 | 读到什么 |
|---|---|
| 裸 Parquet | 先报 `PATH_NOT_FOUND`，之后一直报 `UNABLE_TO_INFER_SCHEMA`，写完才能读 |
| Delta | 一直读到旧版本（6826 行），提交后变成 6831 行 |

原因：裸 Parquet 的静态覆盖先删掉旧文件再写新文件；Delta 先写新文件，最后用一条事务日志记录切换版本。
