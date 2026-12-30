# Earnings Digest Studio

输入公司名称或证券代码，选择自然季度，生成中文横版财报。网页可预览、下载 16:9 PDF 和保存离线 HTML。无需模型密钥。

**[打开在线财报工作室](https://coattail.github.io/Earnings-Digest-Studio/)** · [在线生成腾讯控股 2025 Q4](https://coattail.github.io/Earnings-Digest-Studio/?ticker=0700.HK&period=2025Q4&live=1) · [查看英伟达 SEC 示例](https://coattail.github.io/Earnings-Digest-Studio/?ticker=NVDA&period=2025Q4)

输入美股、港股或 A 股代码（如 `NVDA`、`0700.HK`、`600519`），选择自然季度，点击 **获取数据并生成财报**。浏览器按次向东方财富查询已披露的财务报表，使用与本地版相同的报告模板和计算逻辑。无需安装软件或填写密钥。首次生成时需下载浏览器端运行环境。

- **在线生成**。按报告期中点归入自然季度。美股读取单季度数据，港股、A 股用同一财年相邻累计数据计算单季值，金额按报表币种列示。名录、可用指标和历史深度因公司而异，更新进度取决于数据源。未取得指定季度的营收或归母净利润会提示，缺失数据不会用其他季度代替。
- **查看与保存**。生成后可翻页、展开阅读、保存离线 HTML 或直接下载 16:9 高清图片版 PDF。需要可选中文字时，点击「展开阅读」和「单独打开」，用浏览器打印为 PDF。分享在线生成后的网址会按相同证券和季度重新查询，数据修订后结果可能变化。
- **示例财报库**。8 家公司的 64 份预生成报告来自内置 SEC 快照，可直接阅读、下载。示例与在线查询独立，报告中会列出数据来源。
- **本地版**。需要从 SEC 或 Stock Analysis 取数、导入 CSV、自定义配色或管理本地历史记录时，请按[快速开始](#快速开始)运行。

![英伟达、腾讯控股与贵州茅台的季度财报封面](docs/company-themes.png)

## 公司风格

报告默认随公司匹配主色、辅助色和版式。在本地版输入代码或从候选列表选择公司后，可以在「报告设置」查看色样。预览、离线 HTML 和 PDF 使用相同的封面、图表和表格配色。首页三张封面是固定季度的示例。

- **公司配色**。内置 743 个证券代码的参考配色，包括部分跨市场上市的同一企业。9 类设计涵盖电路、流线、传统、极简、动感、金融、四色、零售和影音。配色以品牌视觉为参考，报告由工作室独立制作，未经各公司官方认证。
- **自动衍生配色**。未收录的公司按名称中的行业线索选取风格，结合证券代码或名称稳定分配颜色。这个过程只在本地进行，不访问外部品牌服务。
- **自选主色**。点击「报告设置」里的色块，自选色仅用于本次报告，也可以点「恢复自动」。系统会为文字与图表调整明暗，增减项保留正负号和独立的颜色。CSV 导入可以按公司名称匹配风格，财务数据仅来自上传文件。
- **扩展风格库**。按已有格式编辑 [美股等市场](app/data/brands_us.csv) 或 [沪深北港](app/data/brands_asia.csv) 的代码、两种六位十六进制色值、风格与显示名。重启后新任务生效。已归档的报告保持原版，重新生成可应用新风格。

## 快速开始

建议使用 Python 3.11 或 3.12。macOS 可运行项目中的 **启动财报工作室.command**，也可以手动启动。

```bash
git clone https://github.com/coattail/Earnings-Digest-Studio.git
cd Earnings-Digest-Studio
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e .
python -m playwright install chromium
python -m uvicorn app.main:app --host 127.0.0.1 --port 8765
```

访问 [本机财报工作室](http://127.0.0.1:8765/)。首次试用可选 **英伟达 · 2025Q4**，无需联网取数。Linux 需要中文字体，Ubuntu 可安装 `fonts-noto-cjk`，首次安装浏览器时可用 `python -m playwright install --with-deps chromium`。

服务默认供单人本地使用。任务历史和导出文件保存在 `data/`，同一服务的使用者能看到生成记录。不要直接开放到公网。用 `EARNINGS_DIGEST_DATA_DIR` 指定其他私有数据目录。

## 一次生成

在项目虚拟环境中可直接执行命令，无需启动网页服务。

```bash
python -m app.cli 英伟达 2025Q4
python -m app.cli "腾讯控股" "2025 年第四季度" --history-window 16
python -m app.cli 600519.SS 2025Q4 --force-refresh
python -m app.cli "示例企业" 2025Q4 --csv quarterly.csv --brand-color "#7143AE"
```

输出 JSON 包含 PDF 和 HTML 绝对路径、报告页数、公司、来源、任务 ID 和本地服务的相对路径。每次生成单独存档，同公司同季度的旧文件不会被覆盖。项目内的 [Codex 技能](skills/earnings-digest-pdf-reporter/SKILL.md) 也可调用新版流程。

## 本地版公司、季度与覆盖范围

| 输入示例 | 主要数据来源 | 注意事项 |
| --- | --- | --- |
| 英伟达、NVIDIA、NVDA、NFLX | [SEC Companyfacts](https://www.sec.gov/search-filings/edgar-application-programming-interfaces) 和 [Stock Analysis](https://stockanalysis.com/stocks/nflx/financials/?p=quarterly) | 支持代码、正式名称和常用中文别名。SEC 缺少可用单季数据时改用标准化季报，整份报告标明所用来源。 |
| 腾讯控股、0700.HK、9988.HK | [Stock Analysis 港股季报](https://stockanalysis.com/quote/hkg/0700/financials/?p=quarterly) | 使用报表币种。例如腾讯在香港上市，财务报表以人民币计。只披露半年的公司可能没有单季值。 |
| 贵州茅台、000001.SZ、920001.BJ | [东方财富财务报表](https://data.eastmoney.com/bbsj/) | 采用营业总收入和归母净利润。营业总收入可能含利息等项目。沪深在主源不足时还会尝试标准化表。 |
| 三星电子、005930.KS | [Stock Analysis](https://stockanalysis.com/quote/krx/005930/financials/?p=quarterly) | 季度及币种以实际报表为准。 |
| 其他市场、私营公司、自有财务口径 | 网页导入 CSV | 仅读取上传值，不发起外部数据请求。 |

检索名录包含 SEC 公开代码与沪深北港证券。**可检索不等于存在指定季度的财报**。没有准确匹配会提示候选。若同名、跨市场或多股类，请优先选择准确代码。没有单季数据时会明确提示，可手动选择其他季度或导入 CSV。不会悄悄改用最近一期。

- `2025Q4`、`Q4 2025` 和 `2025 年第四季度` 等价。自然季度按财务报告期中点归类，封面另列实际截止日、可核实的财年和财季。英伟达截至 2026-01-25 的 FY2026 Q4 对应 2025Q4。
- 根据可用指标决定页数。典型内容包括要点、同比环比、收入构成、利润表、净利润变动归因、现金流、资产负债、研发、回购分红、滚动四季、条件测算、历史表和可点击来源。仅在有可核对材料时显示分部和管理层指引。主流程不自动推测管理层发言或市场预期。
- 必须有本季营收和净利润。历史窗口 8 至 16 季，默认 12 季，缺失期间不插值。同比、环比只比较相应期间。基期非正或当期亏损时不报告常规增长率。滚动数据须有四个连续季度。
- 累计流量按同年同口径的相邻累计额相减，资产负债使用期末余额。稀释每股收益不做年度减法。自由现金流取经营现金流减资本支出，负值保留。该定义可能与公司的调整口径不同。银行单独处理净利息收入，不展示普通企业自由现金流推断。
- 两项利润归因分别为营收差额乘上年净利率、本季营收乘净利率差额。这是数学分解，无法单凭数字证明经营原因。

## 离线与数据更新

随附 8 份由 SEC 公开申报整理的压缩季度序列，覆盖 NVDA、AAPL、MSFT、AMZN、GOOGL、META、TSLA、AVGO 的 2025Q4 等历史期间。每份记录保留原始科目、申报号和衍生字段。可用 `python -m scripts.freeze_facts /path/to/sec-companyfacts` 从已有的 `*-companyfacts.json` 重新整理。使用快照时，报告明确标识“内置快照”。

| 设置 | 用途 |
| --- | --- |
| `EARNINGS_DIGEST_SEC_USER_AGENT` | 在线查询 SEC 时建议设置含真实机构名和联系邮箱的标识。遵守 [SEC 数据访问要求](https://www.sec.gov/search-filings/edgar-search-assistance/accessing-edgar-data)。 |
| `EARNINGS_DIGEST_DISABLE_SOURCE_FETCH=1` | 新版禁止远程取数，只使用有效缓存、快照或导入文件。 |
| `--force-refresh` 或网页刷新选项 | 跳过默认的 12 小时缓存并尝试重新取数。若网络失败而使用旧数据，报告标记缓存或快照。 |

离线检索名录来源为 [SEC](https://www.sec.gov/files/company_tickers.json)、[港交所](https://www.hkex.com.hk/Services/Trading/Securities/Securities-Lists)、[上交所](https://www.sse.com.cn/assortment/stock/list/share/)、[深交所](https://www.szse.cn/market/product/stock/list/index.html) 和 [北交所代码与简称数据](https://github.com/guidebee/china-stock-data)。SEC 名录快照日期为 2026-11-03，沪深北港名录整理于 2026-12-30。可手动运行 `python -m app.services.company_search --refresh` 更新本地 SEC 名录缓存。公司名录、季度数据和本地生成记录分别存储。

## CSV 输入

在首页点击“导入 CSV”，下载示例并**替换样例行**。每个 UTF-8 文件只包含一家公司、一个币种，每行一个自然季度。上限 2 MB 和 400 行。金额用原币单位，资本支出、回购和分红填支出正数，亏损和负经营现金流如实填负数。未知选填项留空。不要把半年或全年累计值直接当作单季数据。

```csv
period,currency,revenue,net_income,operating_cash_flow,capex
2024Q4,CNY,97000000,9700000,11500000,4200000
2025Q4,CNY,120000000,15500000,18600000,6800000
```

仅前四列必填。所有可选列见 `GET /api/template.csv`。CSV 不保存原文件，生成的 PDF、HTML 和历史仍会保存在本地。

## API 和验证

- `GET /api/companies?q=微软` 检索名称与代码。
- `GET /api/deck-theme?company=NVDA` 返回配色、风格及是否匹配风格库。
- `POST /api/decks` 接收表单字段 `company`、`quarter`，可选 `history_window`、`force_refresh`、`file`、`brand_color`，返回 HTTP 202 和任务 ID。
- `GET /api/decks/{id}` 查询进度，完成后返回 `theme`、`preview_url`、`pdf_download_url`、`html_download_url`。失败时提供 `error`。服务重启后未完成的任务需重新提交。
- `GET /api/decks` 列出最近任务。每个进程同时执行两个导出，排队及执行总数限制为八个。
- [本机交互式 API 文档](http://127.0.0.1:8765/docs) 和 [经典版工作流](docs/classic.md) 提供更多细节。经典版保留原有专用公司解析器、IR 材料和电话会附件接口，覆盖范围与新版不同。

```bash
python -m unittest discover -s tests
python scripts/verify_decks.py
```

第二条命令会在临时目录中离线生成四份真实 PDF，检查文字、来源链接、页数及宽高比，包含历史季度多份申报文件的排版测试。

## GitHub Pages

[Pages 工作流](.github/workflows/pages.yml)在 `main` 的站点、报告模板、快照或构建代码更新时自动发布，也支持在 Actions 中手动运行。仅发布 `dist/`。示例报告从[内置快照](#离线与数据更新)离线生成，更新快照只影响示例。在线生成无需等待重新部署。

[构建脚本](scripts/build_browser.py)下载并校验固定版本的 Pyodide、Jinja2、MarkupSafe 与 pdf-lib，将它们与选定的应用文件一同发布。在网页中，证券检索使用随站点发布的名录，浏览器只向东方财富的指定报表接口发送证券代码等查询参数。网页不访问本地服务，不向仓库写入报告或查询历史。取数失败时可检查浏览器是否允许访问 `datacenter.eastmoney.com` 和 `datacenter-web.eastmoney.com`。

按快速开始安装 Python 依赖、Chromium 和中文字体后，可在本地验证同一套静态站点。

```bash
python -m scripts.build_browser
python -m scripts.build_pages
python -m scripts.build_pages_pdfs
python -m scripts.verify_pages
python -m http.server 8080 --bind 127.0.0.1 --directory dist
```

在浏览器访问 [http://127.0.0.1:8080/](http://127.0.0.1:8080/)。网页图标取自 [SVG Logos](https://github.com/gilbarbara/logos) 和 [Simple Icons](https://github.com/simple-icons/simple-icons)，各公司标志仅供识别，权利归原所有者。
