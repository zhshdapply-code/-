# 上证 A 股 + 科创板 ARMS（阿姆士/TRIN）每日跟踪

用公开行情自己计算并持续更新 **上证 A 股 + 科创板** 的 ARMS/TRIN 指标。  
数据文件：[`data/sse_a_star_arms.csv`](data/sse_a_star_arms.csv)

> 这不是交易所官方指数。ARMS/TRIN 是用个股涨跌家数和成交量聚合出来的技术指标；本项目只发布聚合后的指标，不发布个股原始行情。

## 口径

```text
ADL   = 上涨家数 - 下跌家数
ADR   = 上涨家数 / 下跌家数
ARMS  = (上涨家数 / 下跌家数) / (上涨公司成交量 / 下跌公司成交量)
MAARMS = ARMS 的 N 日简单移动平均（默认 N=21）
```

- 股票池：**上证 A 股 + 科创板**（MarketType 33，含 688/689）
- 含已退市股票，避免历史回测的幸存者偏差
- 停牌、无成交、无涨跌幅的股票不计入有效交易
- `volume_unit = share`，成交量单位统一为“股”
- 数据列：`date, market, volume_unit, up_count, down_count, flat_count, total_count, up_volume, down_volume, flat_volume, adl, adr, arms, ma_adl, ma_adr, ma_arms`
- `date` 格式：`YYYYMMDD`
- 初始数据：2026-01-05 起；2026-01-01、01-02 不是交易日

## 每日自动更新

[`.github/workflows/update-arms.yml`](.github/workflows/update-arms.yml) 会在工作日自动运行：

- 时间：**10:30 UTC / 18:30 北京时间**，周一至周五
- 抓取新浪最近 500 根日线 + 前复权因子，重算最近约两年的 ARMS
- 与已有 CSV 合并：新数据覆盖重叠日期，旧数据保留更早历史
- 只有 CSV 发生变化才提交并推送；无新交易日则不提交
- 任一股票抓取失败，脚本退出且不写文件，避免发布残缺数据
- 最新交易日有效股票数低于阈值（默认 2200）时拒绝更新
- 支持手动触发：GitHub 仓库 → Actions → **Update SSE A+STAR ARMS** → Run workflow

GitHub 的定时任务可能有几分钟延迟；如果当天数据源还没更新，第二天会通过 500 根日线窗口自动补上。

## 放到 GitHub 的步骤

1. 在 GitHub 新建仓库（例如 `sse-arms-tracker`）。
2. 将本目录全部文件提交到 `main` 分支。
3. 打开仓库 **Settings → Actions → General → Workflow permissions**，选择 **Read and write permissions** 并保存。  
   这一步是必需的，否则 workflow 里的 `git push` 会失败。
4. 打开 **Actions**，确认已启用 workflows，可先手动 Run workflow 跑一次。
5. 查看 `data/sse_a_star_arms.csv` 是否更新。

如果 `main` 分支开了保护规则（必须走 PR），需要允许 GitHub Actions 直接推送，或改用个人 token；否则每日提交会被拒绝。  
如果某次 workflow 因数据源临时失败，Actions 会显示红色失败；下一次运行会用 500 根日线窗口自动补上缺失日期。

如果本机有 Git：

```bash
git init
git add .
git commit -m "Initial SSE A+STAR ARMS tracker"
git branch -M main
git remote add origin https://github.com/<你的账号>/<仓库名>.git
git push -u origin main
```

> 当前环境没有安装 Git/GitHub CLI，也没有你的 GitHub 凭据，所以我只准备好了本地仓库目录；推送需要你在本机或 GitHub 网页完成。

## 本地运行

依赖只有 `pandas`：

```bash
pip install -r requirements.txt

# 每日增量更新
python update_daily.py --workers 8 --sleep 0.05

# 手动指定文件/区间
python update_daily.py --csv data/sse_a_star_arms.csv --start 20260101 --workers 8

# 历史回算/换数据源（例如从 2026 年初重新算）
python sse_arms.py --source sina --universe sse_a_star \
  --start 20260101 --end 20261218 --window 21 --workers 8 \
  --out data/sse_a_star_arms.csv
```

`sse_arms.py` 还支持 `eastmoney`、`tencent`、`baostock` 数据源，用于回算或作为新浪接口不可用时的备选；每日 workflow 默认只使用 `sina`。

## 数据来源与免责声明

- 股票列表：上海证券交易所公开股票列表（含退市）。
- 日行情：新浪财经公开 K 线接口 + 前复权因子；通过 `source=sina` 计算。
- 本项目的**代码**采用 MIT License（见 [`LICENSE`](LICENSE)）。
- **数据**不在 MIT License 覆盖范围内，其使用和再分发受原始数据提供方条款约束。本项目仅发布聚合指标，建议仅用于研究/学习，不构成投资建议。
- 免费接口可能延迟、限流或调整；如数据源条款不允许公开托管，请停止发布数据文件或改为私有仓库/仅保存 artifact。
- 如果权利人要求，请删除对应数据并停止 workflow。
