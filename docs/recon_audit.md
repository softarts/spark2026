# 批次证据：数据质量、对账、血缘与审计记录

> 来源：从 `solution_design.md` §17（2026-12-25）抽出，`solution_design.md` 中只保留摘要。
> 本文增加了第 4 节"检查项"、第 5 节"测试过程"和第 8 节"与工业界实际运行方式的对照"。第 5 节的命令和输出是 2026-12-27 用用户 `zhourui` 重新实测的结果；2026-12-25 的首次验证用的是用户 `alice`。
>
> 相关文件：`jobs/recon/evidence.py`、`jobs/recon/pipeline.py`、`jobs/recon/test_evidence.py`、`notebooks/04_batch_evidence.ipynb`、README §4.7。

## 1. 目的与边界

对应 JD 中"Partners with stakeholders to deliver controls for regulatory submissions (data quality, lineage, reconciliation, audit evidence)"。验证的是 **Spark 上的控制机制**，不是业务：

- 每次批次运行回答：输入的形状对不对（Schema）？数据本身是否一致（主键、空值、批次日期）？转换有没有丢、多、改数据（对账）？发布出去的是否就是对过账的数据（回读）？由哪些输入文件产生了哪些输出文件（血缘）？用哪份代码、哪个镜像、什么 Spark 配置、哪个用户跑的（运行上下文）？
- 规则：**所有检查都 PASSED 才发布；每次尝试（无论成败）都追加一条证据。**
- 数据载体：一张 5 列的合成交易表（`solution_design.md` §1.2 补充），业务逻辑只有一条 Spark SQL 关联。不做支付或报送规则。

## 2. 分步计划与状态

| 步骤 | 内容 | 状态 |
|---|---|---|
| Step 0 | 证据采集与检查函数（`jobs/recon/evidence.py`）+ 单元测试（本地目录，不依赖 Silo） | **完成**，8/8 通过 |
| Step 1 | 在 Silo（S3A）上跑通：合成批次落地、受控运行、证据表用 Parquet 追加；Local Mode 与 Cluster Mode | **完成** |
| Step 2 | 镜像加入与 Spark 4.1.0 匹配的 Delta Lake，把两张证据表改为 Delta：原子追加、commit 历史；记录上游 Delta 版本号 | 未开始；需先按 Delta 版本矩阵选版本并核实 |
| Step 3 | MERGE、Deletion Vectors、对象存储上的多写入方（`solution_design.md` §14.4 第 4.7 项） | 延后；未实测前标为"待核实" |

按建议采用"先逻辑、后 Delta"：对账与证据本身与表格式无关；Delta 解决的是证据表自身的审计属性（只追加的提交历史、原子写入、版本可查）。

## 3. 实现

| 文件 | 作用 |
|---|---|
| `jobs/recon/evidence.py` | 库：`DatasetContract`（声明的 Schema、主键、非空列、金额列、分组列、事件时间列）、`profile()`、`check_input()`、`reconcile()`、`file_manifest()`、`run_context()`、`append_evidence()` |
| `jobs/recon/pipeline.py` | 演示作业：合成批次生成（可注入缺陷）、Spark SQL 转换、受控运行 `run_batch()`、命令行入口（可 `spark-submit`，失败时退出码 2） |
| `jobs/recon/test_evidence.py` | 单元测试（`unittest`，`local[2]`，临时目录） |
| `notebooks/04_batch_evidence.ipynb` | 一步步演示：正常批次 → 静默丢数 → Schema 漂移 → 修正后重新交付与幂等重跑 → 用 Spark SQL 查询证据 |
| `images/Dockerfile`、`startcluster.sh` | 构建时把输入哈希和 git SHA（含 `-dirty`）写入镜像环境变量 `SPARK_LAB_IMAGE_INPUTS_HASH`、`SPARK_LAB_BUILD_GIT_SHA` |

运行流程：

```text
input/batch_date=<d>/ (Parquet)
   │ profile + check_input        Schema 合同、主键唯一、必填非空、行属于批次日期
   ▼
Spark SQL 转换（INNER JOIN 币种参考表）
   │ reconcile(输入, 转换结果)     行数相等；按币种的行数与金额合计（DECIMAL）相等
   ▼
全部 PASSED？── 否 ──► 不发布，只记证据（FAILED）
   │ 是
   ▼
output/event_date=<d>/  动态分区覆盖（重跑替换而不是追加）
   │ 回读已发布分区，再对账一次（published_readback_*）
   ▼
audit_batch_evidence/          每次尝试一行（追加）
audit_batch_control_totals/    每次尝试 × 输入/输出 × 币种一行
evidence_json/batch_id=<d>/attempt=<n>.json   同一条证据的可读版本（不覆盖已存在的文件）
```

所有路径都在 `s3a://spark-data/users/<用户名>/recon/` 下（`pipeline.py --base` 可以改）。

证据记录的字段：批次、尝试号、run_id、状态、是否发布、开始/结束时间、合同哈希；输入路径、文件数、文件清单 SHA-256（路径、大小、修改时间）、行数、Schema 哈希、最早/最晚事件时间；输出路径、文件数、文件清单 SHA-256、行数；每项检查的期望值与实际值；用户、Spark 版本、应用 ID、master、代码 SHA-256、镜像输入哈希、构建时 git SHA、Spark 配置摘要及（脱敏后的）配置本身。

设计要点：

- **只用 DataFrame / Spark SQL**，聚合在 Executor 上执行，但不向 Executor 分发任何 Python 代码，所以 Cluster Mode 不需要 `--py-files`。
- **金额必须是 DECIMAL。** 金额列不是 DECIMAL 时（例如 Schema 漂移成字符串）不计算控制总数。这一条来自实测：最初版本对漂移后的字符串列求和，得到 `125055.27000000002` 这样看似精确、其实不准的数字。
- **血缘的粒度是文件**：输入和输出文件清单的哈希。同一输入清单哈希表示同一批输入文件；输出清单哈希变化表示输出被重写。这不是完整的列级血缘系统。
- **Spark 配置摘要**：名字像密钥的配置项值替换为 `<redacted>` 后再哈希；每次运行都会变的配置项（应用 ID、名称、Pod IP、端口、生成的 Pod 名前缀等）不参与哈希。排除清单是对比两次 Cluster Mode 运行实际记录的配置得出的，不是猜的。
- **尝试号**：读取已有证据表，取该批次最大尝试号加 1。两个运行同时处理同一批次时不安全（两次 Parquet 追加无法协调），这是 Step 2 要解决的问题之一。

## 4. 检查项与可注入的缺陷

一次通过的运行有 8 项检查；前 4 项检查输入，后 4 项是对账。

| # | 检查名 | 检查内容 | 触发失败的缺陷 |
|---|---|---|---|
| 1 | `schema_contract` | 列名和类型与 `TXN_CONTRACT` 一致（缺列、改类型、多列） | `schema_drift` |
| 2 | `primary_key_unique` | `txn_id` 不重复 | `duplicate_key` |
| 3 | `required_not_null` | 5 个必填列没有 NULL | `null_amount` |
| 4 | `rows_within_batch_date` | 每行 `event_ts` 都属于批次日期 | `late_data` |
| 5 | `row_count_reconciled` | 转换结果行数 = 输入行数 | `unknown_currency`（INNER JOIN 丢行） |
| 6 | `control_totals_match` | 按币种的行数和金额合计，输入与转换结果一致 | `unknown_currency` |
| 7 | `published_readback_row_count_reconciled` | 回读已发布分区的行数 = 转换结果行数 | 只在发布后执行 |
| 8 | `published_readback_control_totals_match` | 回读已发布分区的控制总数 = 转换结果 | 只在发布后执行 |

`schema_contract` 失败时不做转换，5、6 记为 FAILED（`skipped: schema_contract failed`），7、8 不出现。

缺陷由 `pipeline.py --defects` 注入（逗号分隔），定义在 `pipeline.py` 的 `DEFECTS`：

| 缺陷 | 注入方式 |
|---|---|
| `duplicate_key` | 5 行重复出现（同一 `txn_id`），总行数变成 1005 |
| `null_amount` | 3 行 `amount = NULL` |
| `unknown_currency` | 7 行币种改为 `XXX`，参考表中没有 |
| `late_data` | 4 行 `event_ts` 落在前一天 |
| `schema_drift` | `amount` 变成字符串，另加一列 `channel` |

合成数据是确定的：同样的批次日期、行数和 seed 生成同样的数据。

## 5. 测试过程

### 5.0 前提

1. `./startcluster.sh` 已运行，`http://localhost:8080/` 可以打开。
2. 用户已登录 JupyterHub 并启动了 Notebook 服务器。下文的命令默认在该用户的 **JupyterLab Terminal** 中执行，也可以用下面另外两种方式。三种方式都在同一个 Notebook Pod（`user-<用户名>/jupyter-<用户名>`）里运行，环境变量（`SPARK_USER` 等）和 Silo 凭证相同。

   | 方式 | 怎么进入 | 适合 |
   |---|---|---|
   | JupyterLab Terminal | 浏览器打开 `http://localhost:8080/` → JupyterHub → 登录 → Start My Server → JupyterLab 的 Launcher 页点 **Terminal**（或菜单 File → New → Terminal） | 按本文逐条复制命令 |
   | Notebook 单元格 | 新建或打开一个 Notebook；shell 命令前加 `!`（如 `!cd /tmp && python3 ~/work/examples/jobs/recon/test_evidence.py -v`），多行 shell 用 `%%bash` 单元格；5.3 节的 Python 脚本可以去掉 `python3 - <<'EOF'` 和 `EOF` 两行，直接粘贴进单元格 | 想保留输出记录 |
   | Mac 终端 | `kubectl -n user-<用户名> exec -it -c notebook jupyter-<用户名> -- bash` 进入 Pod 后执行；或在单条命令前加 `kubectl -n user-<用户名> exec -c notebook jupyter-<用户名> --` | 不开浏览器 |

   Notebook 单元格里要注意两点：
   - `!python3 pipeline.py ...` 会启动一个**新的 Python 进程和新的 Driver JVM**，跑完就退出，与当前 kernel 的 SparkSession 无关。`04_batch_evidence.ipynb` 用的是另一种方式：`import pipeline` 后在 kernel 里直接调用 `run_batch()`，复用 kernel 的 SparkSession。
   - 5.3 节脚本最后的 `spark.stop()` 粘贴进单元格时会停掉 kernel 的 SparkSession；如果后面还要继续用，去掉这一行。

   2026-12-27 已用 `nbconvert --execute` 验证：Notebook 单元格中 `!python3 .../test_evidence.py` 输出 `Ran 8 tests ... OK`，`%%bash` 单元格中能读到 `SPARK_USER=zhourui`。
3. 确认镜像里的代码就是仓库里的代码，以及运行上下文变量：

```bash
# JupyterLab Terminal
diff -q ~/work/examples/jobs/recon/evidence.py /opt/spark-lab/examples/jobs/recon/evidence.py && echo same-as-image
env | grep -E '^SPARK_(USER|LAB_NAMESPACE|LAB_RUNTIME_IMAGE|LAB_IMAGE_INPUTS_HASH|LAB_BUILD_GIT_SHA)='
```

```bash
# Mac：仓库代码与镜像代码逐个比较
for f in jobs/recon/*.py; do
  diff -q $f <(kubectl -n user-zhourui exec -c notebook jupyter-zhourui -- cat /opt/spark-lab/examples/$f) >/dev/null \
    && echo "$f image==repo" || echo "$f DIFFERS"
done
```

2026-12-27 实测：

```
same-as-image
SPARK_USER=zhourui
SPARK_LAB_RUNTIME_IMAGE=spark-lab-runtime:0.3.0
SPARK_LAB_NAMESPACE=user-zhourui
SPARK_LAB_BUILD_GIT_SHA=25ed68588dcc-dirty
SPARK_LAB_IMAGE_INPUTS_HASH=1fbf9ade806a72a8
jobs/recon/evidence.py image==repo
jobs/recon/pipeline.py image==repo
jobs/recon/test_evidence.py image==repo
```

如果显示 `DIFFERS`，说明改过代码但没重建镜像，先运行 `./startcluster.sh`（按输入哈希重建并导入镜像），再重启 Notebook 服务器。

4. **选一个没用过的批次日期**，或者用新的 `--base`。尝试号是按批次在已有证据表上累加的，证据从不删除，用旧日期会接着之前的号码往下排。下文用 `2026-12-01`、`2026-12-02`、`2026-12-03`。

### 5.1 单元测试（Step 0，不需要 Silo）

```bash
cd /tmp && python3 ~/work/examples/jobs/recon/test_evidence.py -v
```

也可以在 Mac 上直接用镜像运行，不需要集群：

```bash
docker run --rm --entrypoint python3 spark-lab-runtime:0.3.0 \
  /opt/spark-lab/examples/jobs/recon/test_evidence.py -v
```

每个测试在临时本地目录（`file:///tmp/recon-test-*`）落地一个 200 行的批次，运行 `run_batch()`，再断言哪些检查通过、哪些失败。测试关闭了 event log 和 Spark UI，所以不访问 Silo。

| 测试 | 断言 |
|---|---|
| `test_clean_batch_passes_and_publishes` | PASSED、已发布、输入输出都是 200 行、两个清单哈希非空、代码哈希 64 位 |
| `test_duplicate_key` | FAILED、未发布、`primary_key_unique` 失败 |
| `test_null_amount` | FAILED、未发布、`required_not_null` 失败 |
| `test_late_data` | FAILED、未发布、`rows_within_batch_date` 失败 |
| `test_schema_drift_blocks_transform` | `schema_contract` 失败，`unexpected=["channel"]`、`type_changed=["amount"]`；控制总数表没有写出任何文件 |
| `test_unknown_currency_is_silent_loss_caught_by_reconciliation` | 主键、非空检查都通过，只有 `row_count_reconciled` 和 `control_totals_match` 失败 |
| `test_attempts_increment_and_rerun_is_idempotent` | 失败 → 修正 → 原样重跑，尝试号 1、2、3；输出仍是 200 行；证据表 3 行，第 1 行为 FAILED |
| `test_conf_digest_redacts_secrets_and_ignores_run_specific_keys` | 只改密钥值、应用 ID、应用名、Driver 地址时摘要不变；密钥值显示 `<redacted>`；改 `spark.executor.memory` 后摘要改变 |

2026-12-27 实测：

```
test_attempts_increment_and_rerun_is_idempotent ... ok
test_clean_batch_passes_and_publishes ... ok
test_conf_digest_redacts_secrets_and_ignores_run_specific_keys ... ok
test_duplicate_key ... ok
test_late_data ... ok
test_null_amount ... ok
test_schema_drift_blocks_transform ... ok
test_unknown_currency_is_silent_loss_caught_by_reconciliation ... ok
----------------------------------------------------------------------
Ran 8 tests in 13.868s
OK
```

### 5.2 Local Mode，读写 Silo（Step 1）

同一个批次日期连续运行 5 次，模拟"正常交付 → 上游重发带问题的数据 → 再次出问题 → 修正后重发 → 原样重跑"：

```bash
cd /tmp
P=~/work/examples/jobs/recon/pipeline.py
python3 $P --batch-date 2026-12-01 --generate                            ; echo "exit=$?"   # 第 1 次：正常
python3 $P --batch-date 2026-12-01 --generate --defects unknown_currency ; echo "exit=$?"   # 第 2 次：静默丢数
python3 $P --batch-date 2026-12-01 --generate --defects schema_drift     ; echo "exit=$?"   # 第 3 次：Schema 漂移
python3 $P --batch-date 2026-12-01 --generate                            ; echo "exit=$?"   # 第 4 次：修正后重新交付
python3 $P --batch-date 2026-12-01                                       ; echo "exit=$?"   # 第 5 次：不重新落地，原样重跑
```

`--generate` 表示先生成并覆盖落地 `input/batch_date=<d>/`，没有它就直接处理已落地的输入。`python3 pipeline.py` 使用镜像默认的 `local[*]`，Driver 和执行线程都在 Notebook Pod 中。

预期与 2026-12-27 实测（省略 Spark 日志）：

```
batch 2026-12-01 attempt 1: PASSED  published=True  input_rows=1000  output_rows=1000
  [ok  ] schema_contract                              {"missing": [], "type_changed": [], "unexpected": []}
  [ok  ] primary_key_unique                           0 duplicate keys
  [ok  ] required_not_null                            {"account_id": 0, "amount": 0, "currency": 0, "event_ts": 0, "txn_id": 0}
  [ok  ] rows_within_batch_date                       0 rows
  [ok  ] row_count_reconciled                         1000
  [ok  ] control_totals_match                         {}
  [ok  ] published_readback_row_count_reconciled      1000
  [ok  ] published_readback_control_totals_match      {}
exit=0

batch 2026-12-01 attempt 2: FAILED  published=False  input_rows=1000  output_rows=None
  [ok  ] schema_contract                              {"missing": [], "type_changed": [], "unexpected": []}
  [ok  ] primary_key_unique                           0 duplicate keys
  [ok  ] required_not_null                            {"account_id": 0, "amount": 0, "currency": 0, "event_ts": 0, "txn_id": 0}
  [ok  ] rows_within_batch_date                       0 rows
  [FAIL] row_count_reconciled                         993
  [FAIL] control_totals_match                         {"XXX": {"input": {"amount": "4222.37", "rows": 7}, "output": null}}
exit=2

batch 2026-12-01 attempt 3: FAILED  published=False  input_rows=1000  output_rows=None
  [FAIL] schema_contract                              {"missing": [], "type_changed": ["amount"], "unexpected": ["channel"]}
  [ok  ] primary_key_unique                           0 duplicate keys
  [ok  ] required_not_null                            {"account_id": 0, "amount": 0, "currency": 0, "event_ts": 0, "txn_id": 0}
  [ok  ] rows_within_batch_date                       0 rows
  [FAIL] row_count_reconciled                         skipped: schema_contract failed
  [FAIL] control_totals_match                         skipped: schema_contract failed
exit=2

batch 2026-12-01 attempt 4: PASSED  published=True  input_rows=1000  output_rows=1000   （8 项全部 ok）
exit=0

batch 2026-12-01 attempt 5: PASSED  published=True  input_rows=1000  output_rows=1000   （8 项全部 ok）
exit=0
```

要点：

- 第 2 次：所有输入检查都通过，只有对账发现 7 行（金额 4222.37）在 INNER JOIN 中丢失。批次没有发布，第 1 次发布的输出保持不变。
- 第 3 次：Schema 不符时直接停止，不做转换，也不计算控制总数。
- 失败时退出码为 2，调度器可以据此判断失败。

### 5.3 用 Spark SQL 查询证据表

在 JupyterLab Terminal 中运行（`python3 - <<'EOF'` 从标准输入读脚本）：

```bash
cd /tmp && python3 - <<'EOF'
import os
from pyspark.sql import SparkSession
spark = SparkSession.builder.master("local[2]").appName("recon-query").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
B = "s3a://spark-data/users/%s/recon" % os.environ["SPARK_USER"]
spark.read.parquet(B + "/audit_batch_evidence").createOrReplaceTempView("ev")
spark.read.parquet(B + "/audit_batch_control_totals").createOrReplaceTempView("tot")

# 每次尝试一行
spark.sql("""SELECT attempt_no, status, published, input_row_count AS in_rows, output_row_count AS out_rows,
  failed_checks, substr(input_manifest_sha256,1,12) AS in_manifest, substr(output_manifest_sha256,1,12) AS out_manifest,
  substr(code_sha256,1,12) AS code, substr(spark_conf_sha256,1,12) AS conf, user, spark_master
  FROM ev WHERE batch_id='2026-12-01' ORDER BY attempt_no""").show(truncate=False)

# 第 1 次（成功）与第 2 次（丢数）的控制总数
spark.sql("""SELECT attempt_no, side, group_value AS currency, row_count, amount_total FROM tot
  WHERE batch_id='2026-12-01' AND attempt_no IN (1,2) ORDER BY attempt_no, side, currency""").show(truncate=False)

# 发布的行数：5 次运行之后仍是 1000，没有重复
print("published rows:", spark.read.parquet(B + "/output").where("event_date = '2026-12-01'").count())
spark.stop()
EOF
```

2026-12-27 实测：

```
+----------+------+---------+-------+--------+---------------------------------------------------------+------------+------------+------------+------------+-------+------------+
|attempt_no|status|published|in_rows|out_rows|failed_checks                                            |in_manifest |out_manifest|code        |conf        |user   |spark_master|
+----------+------+---------+-------+--------+---------------------------------------------------------+------------+------------+------------+------------+-------+------------+
|1         |PASSED|true     |1000   |1000    |                                                         |2ee70db09a7a|b2bd27ae9c65|747f095a6a07|f21f43bcc383|zhourui|local[*]    |
|2         |FAILED|false    |1000   |NULL    |row_count_reconciled,control_totals_match                |a3aaa4c7ee29|NULL        |747f095a6a07|f21f43bcc383|zhourui|local[*]    |
|3         |FAILED|false    |1000   |NULL    |schema_contract,row_count_reconciled,control_totals_match|8da3eeb5c182|NULL        |747f095a6a07|f21f43bcc383|zhourui|local[*]    |
|4         |PASSED|true     |1000   |1000    |                                                         |310a7a5440d0|27f98deb9715|747f095a6a07|f21f43bcc383|zhourui|local[*]    |
|5         |PASSED|true     |1000   |1000    |                                                         |310a7a5440d0|1b7e1544de0b|747f095a6a07|f21f43bcc383|zhourui|local[*]    |
+----------+------+---------+-------+--------+---------------------------------------------------------+------------+------------+------------+------------+-------+------------+

+----------+------+--------+---------+------------+
|attempt_no|side  |currency|row_count|amount_total|
+----------+------+--------+---------+------------+
|1         |input |CNY     |250      |128517.65   |
|1         |input |EUR     |250      |125055.27   |
|1         |input |SGD     |250      |121703.06   |
|1         |input |USD     |250      |125290.29   |
|1         |output|CNY     |250      |128517.65   |
|1         |output|EUR     |250      |125055.27   |
|1         |output|SGD     |250      |121703.06   |
|1         |output|USD     |250      |125290.29   |
|2         |input |CNY     |248      |127056.41   |
|2         |input |EUR     |249      |125001.60   |
|2         |input |SGD     |248      |120800.30   |
|2         |input |USD     |248      |123485.59   |
|2         |input |XXX     |7        |4222.37     |
+----------+------+--------+---------+------------+

published rows: 1000
```

怎么读这张表：

- **血缘（输入）：** 第 4、5 次的输入清单哈希相同（`310a7a5440d0`），说明第 5 次处理的就是第 4 次落地的同一批文件。第 1 次和第 4 次数据内容相同，但哈希不同，因为重新落地生成了新文件（文件名和修改时间不同）。清单哈希标识的是"哪些文件"，不是"什么内容"。
- **血缘（输出）：** 第 4、5 次的输出清单哈希不同，说明第 5 次重写了输出分区；行数仍是 1000，说明动态分区覆盖是替换而不是追加。
- **失败的尝试没有输出：** 第 2、3 次 `out_rows`、`out_manifest` 为 NULL。
- **控制总数指出丢在哪里：** 第 2 次只有输入侧，`XXX` 7 行、4222.37；第 2 次没有输出侧的行，因为没有发布。
- **运行上下文：** 5 次的代码哈希和配置摘要都相同，说明代码和 Spark 配置没变。

Notebook `04_batch_evidence.ipynb` 第 5 节有同样的查询，使用批次 `2026-11-01`。

### 5.4 Kubernetes Cluster Mode

用 `spark-submit` 提交，Driver 在用户命名空间中以独立 Pod 运行。一个正常批次，一个同时带重复主键和未知币种的批次：

```bash
run() { d=$1; shift
  /opt/spark/bin/spark-submit --master k8s://https://kubernetes.default.svc:443 --deploy-mode cluster \
    --name recon-$d \
    --conf spark.kubernetes.namespace=$SPARK_LAB_NAMESPACE \
    --conf spark.kubernetes.authenticate.driver.serviceAccountName=spark-runner \
    --conf spark.kubernetes.container.image=$SPARK_LAB_RUNTIME_IMAGE \
    --conf spark.kubernetes.container.image.pullPolicy=Never \
    --conf spark.kubernetes.driverEnv.SPARK_USER=$SPARK_USER \
    local:///opt/spark-lab/examples/jobs/recon/pipeline.py --batch-date $d --generate "$@"
}
run 2026-12-02
run 2026-12-03 --defects duplicate_key,unknown_currency
```

说明：

- `driverEnv.SPARK_USER` 必须设置，否则 Driver 里的 `SPARK_USER` 是 `jovyan`，证据路径和 `user` 字段都会错。
- Silo 凭证不在命令行上。Notebook Pod 的 Spark 默认配置里已有 `spark.kubernetes.{driver,executor}.secretKeyRef.*`，从命名空间里的 Secret 注入。
- 代码已在镜像中（`local:///opt/spark-lab/...`），且只用 DataFrame / SQL，不需要 `--py-files`。

查看结果（Mac 或 Terminal 均可）：

```bash
kubectl -n user-zhourui get pods -l spark-role=driver --sort-by=.metadata.creationTimestamp | tail -2
for p in <两个 Driver Pod 名>; do
  echo "$p exitCode=$(kubectl -n user-zhourui get pod $p -o jsonpath='{.status.containerStatuses[0].state.terminated.exitCode}')"
  kubectl -n user-zhourui logs $p | grep -E '^batch |^\s+\[(ok  |FAIL)\]'
done
```

2026-12-27 实测：

```
recon-2026-12-02-a74d4ca2b7312384-driver   0/1     Completed   0          29s
recon-2026-12-03-6e98baa2b7315f65-driver   0/1     Error       0          14s

recon-2026-12-02-a74d4ca2b7312384-driver exitCode=0
batch 2026-12-02 attempt 1: PASSED  published=True  input_rows=1000  output_rows=1000   （8 项全部 ok）

recon-2026-12-03-6e98baa2b7315f65-driver exitCode=2
batch 2026-12-03 attempt 1: FAILED  published=False  input_rows=1005  output_rows=None
  [ok  ] schema_contract                              {"missing": [], "type_changed": [], "unexpected": []}
  [FAIL] primary_key_unique                           5 duplicate keys
  [ok  ] required_not_null                            {"account_id": 0, "amount": 0, "currency": 0, "event_ts": 0, "txn_id": 0}
  [ok  ] rows_within_batch_date                       0 rows
  [FAIL] row_count_reconciled                         998
  [FAIL] control_totals_match                         {"XXX": {"input": {"amount": "4222.37", "rows": 7}, "output": null}}
```

要点：

- Driver 的退出码就是控制结果：检查失败时 Pod 状态为 `Error`，`spark-submit` 报告 `phase: Failed`。
- 输入 1005 行（1000 + 5 行重复）；转换后 998 行 = 1005 − 7 行 `XXX`。
- 作业结束后 Executor Pod 已被删除；Driver Pod 保留，可以看日志。两个应用也出现在 History Server（`/history/`）中。

### 5.5 证据中没有密钥，配置摘要稳定

把证据 JSON 导出到 Mac（`data/silo-export/` 已在 `.gitignore` 中），再用凭证文件里的真实值搜索：

```bash
# Mac，仓库根目录
bash scripts/silo-export.sh spark-data users/zhourui/recon/evidence_json/

python3 - <<'EOF'
import json, glob
creds = {}
for line in open(".lab/credentials.env"):
    line = line.strip()
    if "=" in line and not line.startswith("#"):
        k, v = line.split("=", 1); creds[k] = v.strip().strip('"').strip("'")
files = sorted(glob.glob("data/silo-export/spark-data/users/zhourui/recon/evidence_json/*/*.json"))
text = "".join(open(f).read() for f in files)
print("files:", len(files))
for k in ("SILO_SHARED_SECRET_KEY", "SILO_SECRET_KEY", "JUPYTER_PASSWORD"):
    print(k, "occurrences:", text.count(creds[k]))
for f in files:
    r = json.load(open(f))
    print(f.split("evidence_json/")[1], r["status"], r["spark_master"][:28],
          "conf", r["spark_conf_sha256"][:12], "code", r["code_sha256"][:12], r["user"], r["build_git_sha"])
r = json.load(open(files[-1]))
print("redacted:", sorted(k for k, v in r["spark_conf"].items() if v == "<redacted>"))
EOF
```

2026-12-27 实测：

```
==> Exported 7 objects to .../data/silo-export/spark-data
files: 7
SILO_SHARED_SECRET_KEY occurrences: 0
SILO_SECRET_KEY occurrences: 0
JUPYTER_PASSWORD occurrences: 0
batch_id=2026-12-01/attempt=1.json PASSED local[*]                     conf f21f43bcc383 code 747f095a6a07 zhourui 25ed68588dcc-dirty
batch_id=2026-12-01/attempt=2.json FAILED local[*]                     conf f21f43bcc383 code 747f095a6a07 zhourui 25ed68588dcc-dirty
batch_id=2026-12-01/attempt=3.json FAILED local[*]                     conf f21f43bcc383 code 747f095a6a07 zhourui 25ed68588dcc-dirty
batch_id=2026-12-01/attempt=4.json PASSED local[*]                     conf f21f43bcc383 code 747f095a6a07 zhourui 25ed68588dcc-dirty
batch_id=2026-12-01/attempt=5.json PASSED local[*]                     conf f21f43bcc383 code 747f095a6a07 zhourui 25ed68588dcc-dirty
batch_id=2026-12-02/attempt=1.json PASSED k8s://https://kubernetes.def conf 498737106e11 code 747f095a6a07 zhourui 25ed68588dcc-dirty
batch_id=2026-12-03/attempt=1.json FAILED k8s://https://kubernetes.def conf 498737106e11 code 747f095a6a07 zhourui 25ed68588dcc-dirty
redacted: ['spark.hadoop.fs.s3a.aws.credentials.provider',
           'spark.kubernetes.driver.secretKeyRef.AWS_ACCESS_KEY_ID', 'spark.kubernetes.driver.secretKeyRef.AWS_SECRET_ACCESS_KEY',
           'spark.kubernetes.executor.secretKeyRef.AWS_ACCESS_KEY_ID', 'spark.kubernetes.executor.secretKeyRef.AWS_SECRET_ACCESS_KEY']
```

要点：

- 三种凭证在 7 份证据中出现 0 次。
- 两次 Cluster Mode 运行的应用名、应用 ID、Driver Pod 名都不同，但配置摘要相同（`498737106e11`），说明每次运行都变的配置项已被正确排除。Local 与 Cluster 的摘要不同，因为配置确实不同（master、Kubernetes 配置）。
- `spark.hadoop.fs.s3a.aws.credentials.provider` 的值是类名，不是密钥，但名字里有 `credential`，也被脱敏了。宁可多遮，不可漏遮。
- `secretKeyRef.*` 的值只是 Secret 的名字和键名，不是密钥本身，这里也一并遮掉。
- `build_git_sha` 是构建镜像时的 git SHA，`-dirty` 表示当时有未提交的修改；判断实际执行的代码以 `code_sha256` 为准（第 7 节局限表最后一行）。

### 5.6 Notebook 方式（可选，手动）

打开 `~/work/examples/notebooks/04_batch_evidence.ipynb`，从上到下运行。它用批次 `2026-11-01`，依次演示：正常批次 → 未知币种丢数 → Schema 漂移 → 修正后重新交付和原样重跑 → Spark SQL 查询证据 → 读取一份 JSON 证据。

重复运行 Notebook 时尝试号会继续增长（证据不删除）；最后一个单元格按"最近一次对账失败的尝试"查找，不依赖固定的尝试号。JSON 证据也可以在 Silo Console（`/silo/` → `spark-data` → `users/<用户名>/recon/evidence_json/`）中直接打开。

### 5.7 测试留下的东西

| 留下的内容 | 位置 | 处理 |
|---|---|---|
| 测试批次的输入、输出和证据 | `s3a://spark-data/users/<用户名>/recon/` | 证据设计为只追加，默认保留。需要清空时在 Silo Console 中删除该前缀；这一步不可恢复 |
| Cluster Mode 的 Driver Pod（Completed / Error） | `user-<用户名>` 命名空间 | 只占少量 etcd 记录，不占 CPU 内存；可用 `kubectl -n user-<用户名> delete pod -l spark-role=driver` 删除 |
| 导出到 Mac 的 JSON | `data/silo-export/` | 已被 git 忽略，可直接删除 |
| event log | `s3a://spark-data/spark-logs/` | History Server 使用；删除用户时一并删除 |

## 6. 验证结果汇总

| 场景 | 2026-12-25（alice） | 2026-12-27（zhourui，第 5 节） |
|---|---|---|
| 单元测试 | 8/8 通过 | 8/8 通过（13.9 秒） |
| 正常批次（Local Mode） | 8 项全部 PASSED，发布 1,000 行；回读对账一致 | 相同（批次 2026-12-01 第 1 次） |
| 未知币种（静默丢数） | 输入检查全部通过；`row_count_reconciled` 实际 993（期望 1000），`control_totals_match` 显示 `XXX` 7 行、4222.37 只在输入侧；未发布，第 1 次的输出不变 | 相同（第 2 次） |
| Schema 漂移 | `schema_contract` 失败：`type_changed: ["amount"]`、`unexpected: ["channel"]`；跳过转换和对账 | 相同（第 3 次） |
| 修正后重新交付 + 原样重跑 | 都 PASSED；输入清单哈希相同、输出清单哈希不同；发布行数仍是 1,000 | 相同（第 4、5 次） |
| Cluster Mode | 正常批次退出码 0；重复主键 + 未知币种批次退出码 2，三项检查失败 | 相同（批次 2026-12-02、2026-12-03） |
| 配置摘要 | 两次 Cluster Mode 的 `spark_conf_sha256`、`code_sha256` 相同；Local 与 Cluster 不同 | 相同 |
| 凭证 | 11 份证据 JSON 中 Silo 共享密钥、root 密钥、管理员密码均出现 0 次；`secretKeyRef` 值为 `<redacted>` | 7 份证据 JSON，均 0 次 |

## 7. 已知局限（Step 1 的 Parquet 版本）

| 局限 | 影响 | 由谁解决 |
|---|---|---|
| 证据表的追加和 JSON 写入是三次独立写入，不原子 | 中途失败可能只留下一部分证据 | Step 2（Delta 原子提交） |
| "只追加"只是约定 | 有写权限的人可以删除或覆盖 Parquet 文件；共享 Silo 凭证下用户之间也能互相改（`solution_design.md` §16.4） | Step 2 提供提交历史，但存储层权限仍是共享凭证 |
| 动态分区覆盖在 S3A 上不是原子的 | 覆盖过程中读者可能看到空分区或部分数据 | Step 2（Delta `replaceWhere`） |
| 并发运行同一批次时尝试号可能重复 | 两条证据号码相同 | Step 2；或调度层保证同一批次串行 |
| 输入表不是 Delta | 输入只能用文件清单哈希标识，没有版本号；重新落地相同内容也会得到新的清单哈希（5.3 节） | 上游改为 Delta 后记录 `versionAsOf` |
| `build_git_sha` 可能落后 | 只改了文档时镜像不重建，git SHA 仍是上次构建时的；`-dirty` 表示构建时有未提交修改 | 以 `code_sha256`（运行时对实际执行的源文件求哈希）为准 |

## 8. 与工业界实际运行方式的对照

### 8.1 总体对照

本实验里由人在 Terminal 或 Notebook 中手动运行，是为了看清每一步。生产环境中一般没有人手动跑批次，流程大致如下：

| 环节 | 本实验 | 工业界常见做法 |
|---|---|---|
| 开发 | Notebook、Terminal | 相同：Notebook 用于探索和调试，代码写成模块或包（类似 `evidence.py`、`pipeline.py`） |
| 测试 | 手动运行 `test_evidence.py` | 提交代码时由 CI 自动运行单元测试（类似 `test_evidence.py`，用 `local[*]`、不连存储），通过后才能合并 |
| 打包与发布 | 代码复制进镜像，`startcluster.sh` 构建 | CI 构建带版本号的镜像或 Python wheel，部署工具把作业定义发布到各环境 |
| 触发 | 人手动执行命令 | 调度器按时间或上游数据到达触发：Airflow、Control-M、AWS Step Functions + EMR；Databricks 上是 Lakeflow Jobs（可以运行 Notebook、Python 脚本、wheel、SQL、pipeline 等任务，按依赖编排） |
| 运行 | Local 或 Cluster Mode | 批处理基本用独立的作业集群或 Cluster Mode，相当于本实验的 5.4 节；交互式 Notebook 集群不用于正式批次 |
| 成败判断 | 看输出和退出码 2 | 调度器根据任务状态（退出码或异常）判定失败，下游任务不运行，并触发告警和人工处理 |
| 质量检查 | 自写的 `check_input()`、`reconcile()` | 自写检查，或者用现成框架：Databricks 管道的 expectations（每条规则可选保留并计数、丢弃、或让更新失败）、Great Expectations、Deequ 等。跨层对账（输入与输出的行数、金额合计）通常仍需自己写，和本实验相同 |
| 证据与血缘 | Parquet 证据表、文件清单哈希 | Delta 表（提交历史可查）加上目录服务的访问控制；Unity Catalog 等平台自动记录表级和列级血缘 |

Databricks 官方的建议是：生产 ETL 用 Lakeflow Jobs 编排，作业定义放在 Declarative Automation Bundle 中，用 CLI 校验、部署和运行；数据质量用 pipeline expectations，必要时把 `FAIL UPDATE` 的校验放在单独任务里，失败时下游任务不运行（[Lakeflow Jobs 与生产调度](https://answers.databricks.com/schedule-run-spark-jobs-production)、[生产 ETL 的运行方式](https://answers.databricks.com/tool-orchestrate-data-pipelines)、[质量检查通过才触发下游](https://answers.databricks.com/trigger-job-only-new-data-passes-quality-checks)、[Python wheel 任务](https://docs.databricks.com/aws/en/jobs/how-to/use-python-wheels-in-workflows)）。内容经过转述。

本实验已经覆盖的部分：单元测试可以直接放进 CI；`pipeline.py` 的退出码设计（PASSED 为 0，失败为 2）可以直接被调度器使用；5.4 节的 Cluster Mode 就是生产批处理的运行形态。没有做的部分是 CI、调度器和告警，按项目范围（`solution_design.md` §1.2）不引入 Airflow 等组件。

### 8.2 生产链路：打包成镜像，由调度器触发

真实做法是把**作业代码**（`pipeline.py`、`evidence.py`）打包，由调度器按触发条件提交执行。**测试代码**（`test_evidence.py`）不由调度器运行，它在 CI 里、打包之前运行，是"能不能打包发布"的关卡。

```text
开发者提交代码
   │
   ▼
CI ── 运行单元测试 test_evidence.py（local[*]，不连存储）── 失败 ──► 不能合并、不打包
   │ 通过
   ▼
构建带版本号的制品
   ├─ Spark on Kubernetes：镜像 recon-job:1.4.2（含 pipeline.py、evidence.py 和固定版本的依赖）
   └─ Databricks：Python wheel，运行在 Databricks Runtime 上（也可以用自定义容器）
   │ 推送到镜像仓库 / 制品仓库
   ▼
部署作业定义（引用制品的版本号）：Airflow DAG、Control-M 作业、Databricks Bundle 等
   │
   ▼
调度器：等待触发条件（时间、上游完成、文件到达）── 满足 ──► 提交作业，传入参数 --batch-date <d>
   │
   ▼
Spark 作业以 Cluster Mode / 作业集群运行 pipeline.py
   │ 退出码 0：PASSED，已发布        退出码 2：控制检查失败，未发布
   ▼
调度器：0 → 运行下游任务；非 0 → 下游停住，告警，按策略重试或等人工处理
```

和本实验的对应关系：

| 生产环节 | 本实验中的对应物 | 差别 |
|---|---|---|
| 作业镜像 | `spark-lab-runtime:0.3.0`，`images/Dockerfile` 把 `jobs/` 复制到 `/opt/spark-lab/examples/` | 本实验 Notebook、Driver、Executor 共用一个镜像，镜像里也带了测试代码和示例；生产一般每个作业（或作业组）有独立镜像，只放作业代码 |
| 版本标识 | 镜像环境变量 `SPARK_LAB_IMAGE_INPUTS_HASH`、`SPARK_LAB_BUILD_GIT_SHA`，证据里的 `code_sha256` | 生产用镜像 tag 加 digest；证据里记录 digest 更可靠 |
| 提交命令 | 5.4 节的 `spark-submit ... local:///opt/spark-lab/examples/jobs/recon/pipeline.py --batch-date <d>` | 生产由调度器发出，例如 Airflow 的 Kubernetes / Spark 相关 operator，或 Spark Operator 的 `SparkApplication` |
| 触发 | 人手动执行 | 调度器（8.3 节） |
| 成败 | 人看输出 | 调度器读退出码 |

### 8.3 触发和文件检测由谁来做

**由调度器做，不写在处理代码里。** 处理代码只负责"给我一个批次，我处理它并证明结果是对的"。

| 职责 | 放在调度器 | 放在处理代码（`pipeline.py`） |
|---|---|---|
| 什么时候跑：定时、上游作业完成、文件到达 | 是 | 否 |
| 等待和超时：数据迟到时等多久，超时告警 | 是 | 否 |
| 依赖：上游 A、B 都完成才跑；本作业成功后才跑下游 | 是 | 否 |
| 重试、补跑历史批次、同一批次不并发 | 是 | 否，但代码要**幂等**（重跑同一批次不重复数据，本实验已实现，5.2 节第 5 次） |
| 处理哪个批次 | 调度器作为参数传入（`--batch-date`） | 代码只接收参数，不自己去"找最新的文件" |
| 数据到了以后，内容对不对：Schema、主键、完整性、对账 | 否 | 是。调度器只能判断"文件在"，不能判断"内容对" |

常见的文件检测工具：

- Airflow：`S3KeySensor` 等待 S3 上的一个或多个 key 出现，支持 deferrable 模式，等待期间不占 worker（[Airflow S3 sensors](https://airflow.apache.org/docs/apache-airflow-providers-amazon/9.28.0/_api/airflow/providers/amazon/aws/sensors/s3/index.html)）。
- Control-M：File Watcher 作业检测文件的创建或删除；可以要求文件达到最小大小并在一段时间内不再增长，避免读到写了一半的文件（[File Watcher](https://documents.bmc.com/supportu/controlm-saas/en-US/Documentation/File_Watcher_Job.htm)、[ctmfw](https://documents.bmc.com/supportu/controlm-saas/en-US/Documentation/ctmfw.htm)）。AWS 有一个用 Control-M 监视 S3 文件再触发下游作业的示例（[AWS Prescriptive Guidance](https://docs.aws.amazon.com/prescriptive-guidance/latest/control-m-batch-scheduler/event-based.html)）。
- Databricks Lakeflow Jobs：file arrival trigger 监视 Unity Catalog 外部位置或 volume，有新文件时启动作业；也有 table update trigger，在表更新后启动（[file arrival triggers](https://docs.databricks.com/gcp/en/jobs/file-arrival-triggers)）。
- AWS 原生：S3 事件通知 → EventBridge → Step Functions，再提交 EMR 或 Glue 作业。

内容经过转述。

**等"完成标记"，不等数据文件。** 数据由多个文件组成，看到第一个文件不代表写完了。常见约定是上游写完所有数据文件后，最后写一个标记文件，调度器只等这个标记：

```text
landing/transactions/batch_date=2026-12-01/part-00000.parquet
landing/transactions/batch_date=2026-12-01/part-00001.parquet
landing/transactions/batch_date=2026-12-01/_SUCCESS            ← Spark 默认写出的空标记
landing/transactions/batch_date=2026-12-01/_control.json       ← 或上游写的控制文件：{"rows": 1000, "amount_total": "500566.27", "files": 2}
```

控制文件还有第二个作用：它是**上游声明的**行数和金额合计。处理代码拿它和实际读到的数据对账，就能发现"文件到了但不完整"（例如少传了一个文件），这是调度器做不到的。本实验目前只做了"输入 vs 转换结果"的对账，没有"上游声明 vs 实际落地"的对账；如果要做，加在 `check_input()` 里即可，触发仍然留给调度器。

结论：调度器负责"什么时候、按什么顺序、等什么"；处理代码负责"参数化、幂等、自己证明结果正确"。两者通过参数（批次号）和退出码连接。本实验的 `pipeline.py` 已经是这个形状：不做等待和轮询，接收 `--batch-date`，用退出码报告结果。
