# 因子積木與計算欄位

版本：1.0
更新日期：2026-12-17

## 策略積木的五個階段

以月末動能排名為例，先按規則的用途分辨所需積木。

| 階段 | 識別碼範圍 | 要核對的規則 |
| --- | --- | --- |
| 數據積木 | `BLK-DATA-*` | 決策時已知的收市價、交易日曆與歷史成分股 |
| 因子積木 | `BLK-FAC-*` | 以完整月份計算動能，按同期分數排名並產生訊號 |
| 風控積木 | `BLK-RISK-*` | 是否允許沽空、持倉風險上限與暫停交易條件 |
| 倉位積木 | `BLK-SIZE-*` | 各標的目標權重、數量增量與每次調倉比例 |
| 回測積木 | `BLK-BT-*` | 再平衡日期、成交時點、費用、滑點與驗證流程 |

本表的指標、數學、轉換、滾動窗口及橫截面運算均用於組合因子。按用途分類後，才查閱 `op-registry-v1.json` 的 `block_kind`、正式運算名稱與適用位置。設定檔只使用結構描述允許的欄位及運算名稱。

規則已明確但缺乏支援時，回覆 `unsupported_needs_new_building_block`，逐項列出 `missing_drawer`（`DATA`、`FAC`、`RISK`、`SIZE` 或 `BT`）及相符的 `missing_block_id`（`BLK-<drawer>-<specific-rule>`）。註明建議新增的識別碼和缺少的功能，暫停產生可執行設定。

## 計算次序

`computed_fields[]` 會按設定檔列出的先後次序計算。每個積木產生一個具名欄位，後面的積木、訊號、選股或配置規則可以引用該欄位。所有會改變回測結果的運算都由共享 Rust 引擎處理，桌面閘道亦由 Rust 負責驗證、排程與傳送設定。

請核對 `app/contracts/generated/op-registry-v1.json` 的 `block_kind`、`canonical_id`、`usage_sites` 及 [Rust 編譯器](../../../rust/lo2cin4bt_core/src/strategy_compiler/)。例如 `indicator.sma` 和 `math.add` 同屬因子積木，設定檔的 `op` 仍沿用各自的運算名稱。自訂運算可使用[公式指標](../../../docs/rust-fast-path-coverage.md#formula-indicator-dsl)。

## 指標與回報

| 操作名稱 | 中文用途 | 主要欄位 |
| --- | --- | --- |
| `indicator.formula` | 自訂公式指標，亦可作為[固定到期突破策略](../../../docs/backtest-config-and-contracts.md#formula-breakout-with-fixed-expiry)的訊號來源 | `type` 使用 `formula`，`expression` 與 `definition` 二選一，可加 `params` |
| `indicator.sma` | 簡單移動平均線（Simple Moving Average） | `source`, `period` |
| `indicator.ema` | 指數移動平均線（Exponential Moving Average） | `source`, `period` |
| `indicator.momentum` | 按資料列數計算動能（Momentum） | `source`, `period` |
| `return.period_to_date` | 用官方交易日曆計算月、季或年初至今回報 | `source`, `period`；可用時間包含基準價 |
| `indicator.calendar_return` | 按已完成月份計算回報；可表達最近一個月及 12-1 動能 | `source`, `sampling`, `start_lag`, `end_lag` |
| `indicator.volatility` | 滾動年化波動率（Annualized Volatility） | `source`, `period`, `annualize` |
| `indicator.rsi` | 相對強弱指數（RSI） | `source`, `period`, `smoothing`（預設 simple；wilder 以首 N 次連續變動初始化，遇缺值重新暖機，沿用所有依賴的最晚可用時間） |
| `indicator.macd` | 移動平均匯聚背馳（MACD）的線、訊號線或柱狀值 | `source`, `fastperiod`, `slowperiod`, `signalperiod`, `output` |
| `indicator.atr` | 平均真實波幅（ATR） | `high_source`, `low_source`, `close_source`, `period`, `method` |
| `indicator.bollinger` | 保力加通道（Bollinger Bands）的中、上、下、寬度或百分比位置 | `source`, `period`, `stddev`, `band` |
| `indicator.zscore` | 時間序列標準分數（Rolling Z-score） | `source`, `period` |
| `indicator.percentile` | 時間序列滾動百分位數（Rolling Percentile） | `source`, `period`, `percentile` |

## 數學運算

| 操作名稱 | 中文用途 | 主要欄位 |
| --- | --- | --- |
| `math.add` | 兩個欄位相加，或欄位加常數 | `source` + `right_source` 或 `value` |
| `math.subtract` | 兩個欄位相減，或欄位減常數 | `source` + `right_source` 或 `value` |
| `math.multiply` | 兩個欄位相乘，或欄位乘常數 | `source` + `right_source` 或 `value` |
| `math.divide` | 兩個欄位相除，或欄位除常數；除數為零時輸出缺值 | `source` + `right_source` 或 `value` |
| `math.negate` | 改變正負號 | `source` |
| `math.abs` | 取絕對值 | `source` |
| `math.clip` | 將數值限制在上下界之間 | `source`, `lower`, `upper` |

## 欄位轉換

| 操作名稱 | 中文用途 | 主要欄位 |
| --- | --- | --- |
| `transform.lag` | 將同一資產欄位延後指定資料列，避免偷看未來 | `source`, `period` |
| `transform.fill_missing` | 用指定常數填補缺值 | `source`, `value` |
| `transform.where` | 按條件在兩個欄位或常數之間選值 | `source`, `condition`, 比較值、真值、假值 |

## 滾動窗口運算

| 操作名稱 | 中文用途 | 主要欄位 |
| --- | --- | --- |
| `rolling.min` | 過去窗口最小值 | `source`, `period` |
| `rolling.max` | 過去窗口最大值 | `source`, `period` |
| `rolling.sum` | 過去窗口總和 | `source`, `period` |
| `rolling.median` | 過去窗口中位數 | `source`, `period` |
| `rolling.correlation` | 兩個欄位的過去窗口相關係數 | `source`, `right_source`, `period` |

## 跨資產因子積木（`BLK-FAC-*`）

| 報告識別碼 | 設定檔運算 | 計算方式 |
| --- | --- | --- |
| `BLK-FAC-CROSS-ASSET-RATIO` | `cross_asset.ratio` | `numerator_symbol` 的數值除以 `denominator_symbol` 的數值 |
| `BLK-FAC-CROSS-ASSET-SPREAD` | `cross_asset.spread` | `left_symbol` 的數值減去 `right_symbol` 的數值 |

例如把 `universe.symbols` 設為 `["SPY", "XLY", "XLP"]`，在 `computed_fields` 直接使用兩隻 ETF 的同期行情，毋須外部特徵 CSV。

```json
[
  {"name": "xly_xlp_ratio", "op": "cross_asset.ratio", "numerator_symbol": "XLY", "denominator_symbol": "XLP", "field": "close"},
  {"name": "xly_xlp_spread", "op": "cross_asset.spread", "left_symbol": "XLY", "right_symbol": "XLP"},
  {"name": "ratio_sma", "op": "indicator.sma", "source": "xly_xlp_ratio", "period": 20}
]
```

兩個代號都必須在投資池內。`field` 可選 `open`、`high`、`low`、`close`（預設）或 `volume`。任一輸入或結果為非有限值時輸出缺值。分母小於或等於零時，比率亦為缺值。兩筆行情都可用後，同一列的所有標的均取得相同結果。

在[日線範例](../../../docs/ai/AI_MANUAL_SKILL.md#cross-asset-factors)中，XLY / XLP 收市價比率達 1.8 或以上時，以 100% SPY 為目標，低於 1.8 時全部轉為現金。兩個動作均設 `offset_bars: 1` 及 `price: "open"`，於下一個交易日開市成交。改用均線門檻時，以 `right_field` 引用 `ratio_sma`。若在多標的 `rebalance.event_window` 的 `when` 條件引用比率，須指定欄位及標的，例如 `{"field":"xly_xlp_ratio","symbol":"SPY"}`。

## 同期資產比較

橫截面（cross-section）代表「只比較同一日期的不同資產」，不會將不同日期混在一起。

| 操作名稱 | 中文用途 | 主要欄位 |
| --- | --- | --- |
| `cross_section.rank` | 同期資產排名 | `source`, `method`, `ascending` |
| `cross_section.percentile` | 將同期排名轉成 0 至 1 百分位 | `source`, `method`, `ascending` |
| `cross_section.zscore` | 同期資產標準分數 | `source` |
| `cross_section.winsorize` | 按同期資產分布收窄極端值 | `source`, `lower`, `upper` |

## 組合範例：B = (1 + r)W

```json
[
  {
    "name": "recent_1m_return",
    "op": "indicator.calendar_return",
    "source": "close",
    "sampling": "month_end",
    "start_lag": 1,
    "end_lag": 0
  },
  {
    "name": "momentum_12_1",
    "op": "indicator.calendar_return",
    "source": "close",
    "sampling": "month_end",
    "start_lag": 12,
    "end_lag": 1
  },
  {
    "name": "one_plus_recent_return",
    "op": "math.add",
    "source": "recent_1m_return",
    "value": 1.0
  },
  {
    "name": "adjusted_momentum_score",
    "op": "math.multiply",
    "source": "one_plus_recent_return",
    "right_source": "momentum_12_1"
  }
]
```

## 時間與資料規則

1. 積木按列出的次序執行；引用另一個計算欄位時，來源必須先定義。
2. 收市價產生的欄位只可在收市資料可用後使用；一般應在下一個可成交時點執行。
3. `indicator.calendar_return` 使用已完成月份。`end_lag: 0` 代表最近完成月份，不代表未完成月份。
4. 滾動窗口只讀當前及過去資料列。未累積足夠觀察值時輸出缺值，不會補造資料。
5. `cross_section.*` 只在同一日期比較資產，並忽略該日期的非有限值。
6. 新積木必須同時更新 Rust 實作、操作登記表、策略 schema、EngineRequest schema、Rust 操作 enum、測試及本表。

## 新運算的執行條件

操作登記表中的 `supported` 只表示該運算已有實作。每個 `op` 與 `usage_site` 組合仍須在
`backtester/contracts/runtime/execution-capability-authority-v1.json` 明確登記，編譯後的
`EngineRequest` 亦須通過 [Rust 預檢](../../../rust/lo2cin4bt_core/src/preflight.rs)。
新增運算或使用位置須備妥實作、輸出與明細契約、讀寫驗證及專項測試。缺少證據時，預檢須在載入數據前拒絕執行。測試亦須拒絕重複宣告。沿用共用的 Rust 執行路徑及分類規則。

登記表中的 `supported` 只說明運算本身已有支援。每個 `op` 與 `usage_site` 組合都須在
`backtester/contracts/runtime/execution-capability-authority-v1.json` 唯一登記，編譯後的
`EngineRequest` 亦須通過 [Rust 預檢](../../../rust/lo2cin4bt_core/src/preflight/)。
新增運算或使用位置時，須提供實作、輸出及明細契約、讀寫驗證與測試。缺少證據時應在載入資料前拒絕執行，並沿用共用的 Rust 路徑判定及計算邏輯。

### Quarterly rebalancing, percentage ranks and partial target adjustment

A daily rank or fixed allocation may use `calendar.quarter_start` and
`calendar.quarter_end` on official trading sessions. The first observed session
uses the existing month-start convention. An incomplete final quarter has no
end signal solely because input data stopped. A next-open rank uses the decision
from the previous completed session.

For long-only ranks replace `top_n` with `top_pct`. For signed ranks replace
each fixed side independently with `long_top_pct` or `short_bottom_pct`.
Percentages are in (0, 1] and their sum cannot exceed one. The Rust selector
counts only eligible instruments with finite scores on the decision row.
Rounding defaults to `floor`. `round` breaks halves upward and `ceil` rounds up.
A zero count leaves that side flat. The long side takes its ranked slots first
when rounding leaves too few distinct instruments for both tails. An explicit
holdings cap still applies.

Under `rebalance`, `adjustment_fraction` defaults to 1. An adjustment of 0.25
moves one quarter of the distance from current marked holdings to the ideal
target. `initial_entry` defaults to `full`; choose `partial` to apply the same
fraction on first entry. For example, +0.40 moving toward -0.40 at 0.25
produces +0.20. Cash and margin accounts size from actual signed quantity and
the causal reference quote, then round once to the venue lot increment.

### 官方交易日排程與截至本期回報

日線換倉使用封存的交易所 session label。以 `calendar.month_nth_trading_day` 的正整數 `ordinal` 指定月內交易日序數。以 `calendar.weekday` 的 `weekday` 指定英文星期全名，可用 `window.offset_days` 指定相鄰曆日與 `same_week`、`same_month` 限制。官方休市跳過整窗，開市缺行情會拒收。

`return.period_to_date` 取決策價格流的 `close`，`period` 支援 month、quarter、year。以前一週期最後正式交易日收市作基準。基準缺失或價格無效時為 NaN。

百分比選股以股池及 max_positions 的較小值為上限。超額時按取整後兩側需求比例分配，剩餘一席給餘數較大一側，餘數相同則留空。`initial_entry` 依該換倉相位前的實際持倉判斷。整股取整後仍空倉、清倉後再進場，都會重新套用首倉設定。


### 決策快照與獨立成交視窗

在 `rebalance.trigger` 指定官方交易日條件，配合 `rebalance.event_window.op = target.event_window`。目標可使用固定 `weights`，或以 `when` 比較具名特徵後，在 `weights_if_true` 與 `weights_if_false` 中選取其一。支援巢狀 `all`、`any` 與 `gt/ge/lt/le/eq`。多標的執行特徵須指定 `symbol`。所有分支限投資池內的非負權重，總和最多為一，全零代表保持現金。

`missing = require_all_inputs` 要求每項輸入都已可用，即使其中一項已足夠決定布林值。每次決策記錄來源交易日、觀察與可用時間、實際輸入、選定權重及預定進出時段。外部觀察按來源交易日查找，可用時間必須早於入場拍賣。使用者應核對資料集聲明的發布時間模型。

`fill_model.actions` 宣告一個 entry/set_target_weights 及一個 exit/flatten。每個動作各自指定 open 或 close。入場偏移以決策後的交易日計算。退出可選 `exit_anchor = entry` 加正交易日偏移，或 `month_end` 加零偏移。窗口內維持原持倉至退出，費用由共用帳本計算。

### 已公告事件與閒置現金

策略可在既有 `target.event_window` 使用 `exit_anchor: announced_end`，提交含 `event_id`、`published_at`、`start`、`end` 的公告修訂紀錄。每個決策收市只讀取此前已公布的最新修訂。入場拍賣落在開始日前一個官方交易日，退場拍賣使用當時鎖定的結束日。同一事件完成決策後不再排程。

現金帳戶可選用 `simulation.account.idle_cash_interest_policy`。以 `rate_feature_id` 指向含顯式發布時間的封存外部欄位，單位為年化小數（精度至十億分之一），以 `day_count` 指定 ACT/360 或 ACT/365。引擎從評分期首列起，以上一收市前已公布且在有效期內的利率，按實際曆日數計算相鄰收市後自由現金的單利，下個交易日開市處理委託前入帳。首列沒有上一期，因此沒有期初利息。共用帳戶每期只入帳一次，金額按貨幣最小增量取最接近的偶數。支援即時交割的 v4／v5 共用帳。未啟用計息的設定維持原有帳本語義。

### 截面資料與交易執行

| 操作 | 使用方式 |
| --- | --- |
| `data.panel_pit` | 以相對路徑及 SHA-256 固定 `workspace/datasets/` 內的 `panel_pit.v1`。將 `fields` 中以 `pit_` 開頭的欄位名稱對應至指標。日線排名只使用正式收市時已知且生效的修訂，並按歷史成分股及退市時間篩選。 |
| `execution.overlapping_tranches` | 股票保證金 v5 帳戶使用 `event_tranches`。每筆事件在 `available_at` 後首次開市獨立成交，入場日為第一日，在第 `tranche_hold_sessions` 個交易日收市平倉。 |
| `cost_model.liquidity_impact` | 將固定滑點設為零，以先前完整交易日的平均成交金額、波動率及委託金額計算平方根衝擊，並按 `cap_bps` 設上限。 |
| `rebalance.partial_adjustment_rate` | 每次依實際持倉與目標的差距調整指定比例，首次入場亦適用。不得同時設定 `adjustment_fraction` 或 `initial_entry`。 |

巴西 B3 普通股票交易時段使用 `XBSP` 及 `America/Sao_Paulo`。日曆涵蓋 2016 至 2026 年。資料要求、帳戶限制及成交核對見[設定與契約](../../../docs/backtest-config-and-contracts.md#point-in-time-panels-and-historical-universe-constituents)。
