"""
DistributionTest_statanalyser.py

【功能說明】
------------------------------------------------------------
本模組為 lo2cin4bt 統計分析模組，負責對預測因子進行分布檢定（如常態性、偏態、峰態等），評估數據分布特性，輔助模型選擇與風險評估。

【流程與數據流】
------------------------------------------------------------
- 繼承 Base_statanalyser，作為統計分析子類之一
- 檢定結果傳遞給 ReportGenerator 或下游模組

```mermaid
flowchart TD
    A[DistributionTest] -->|檢定結果| B[ReportGenerator/下游模組]
```

【維護與擴充重點】
------------------------------------------------------------
- 新增/修改檢定類型、參數、圖表邏輯時，請同步更新頂部註解與下游流程
- 若介面、欄位、分析流程有變動，需同步更新本檔案與 Base_statanalyser
- 統計結果格式如有調整，請同步通知協作者

【常見易錯點】
------------------------------------------------------------
- 數據點不足或極端值過多會導致檢定結果異常
- 欄位型態錯誤或缺失值處理不當會影響分析正確性
- 統計結果格式不符會影響下游報表或流程

【範例】
------------------------------------------------------------
- test = DistributionTest(data, predictor_col, return_col)
  result = test.analyze()

【與其他模組的關聯】
------------------------------------------------------------
- 繼承 Base_statanalyser，檢定結果傳遞給 ReportGenerator 或下游模組
- 需與 ReportGenerator、主流程等下游結構保持一致

【參考】
------------------------------------------------------------
- scipy、pandas 官方文件
- Base_statanalyser.py、ReportGenerator_statanalyser.py
- 專案 README
"""

import math
from typing import Any, Dict

import pandas as pd
from rich.table import Table
from scipy.stats import anderson, kstest, kurtosis, norm, skew

from .Base_statanalyser import BaseStatAnalyser


class DistributionTest(BaseStatAnalyser):
    """分佈檢驗模組，評估數據是否符合正態分佈"""

    @staticmethod
    def _format_metric_cell(value: Any) -> str:
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            number = float(value)
            if math.isfinite(number) and number != 0.0 and (abs(number) < 1e-3 or abs(number) > 1e3):
                return f"[#1e90ff]{number:.3e}[/#1e90ff]"
            return f"[#1e90ff]{number:.3f}[/#1e90ff]"
        if isinstance(value, str) and value.replace(".", "", 1).isdigit():
            try:
                number = float(value)
                if math.isfinite(number) and number != 0.0 and (abs(number) < 1e-3 or abs(number) > 1e3):
                    return f"[#1e90ff]{number:.3e}[/#1e90ff]"
                return f"[#1e90ff]{number:.3f}[/#1e90ff]"
            except Exception:
                return str(value)
        return str(value)

    def analyze(self) -> Dict:
        from utils import get_console, show_info, show_step_panel

        console = get_console()
        # NOTE: translated to English.
        panel_content = (
            "🟢 選擇用於統計分析的預測因子\n"
            "🟢 收益率相關性檢驗[自動]\n"
            "🟢 ADF/KPSS平穩性檢驗[自動]\n"
            "🟢 ACF/PACF 自相關性檢驗[自動]\n"
            "🟢 輸出 ACF 或 PACF 互動圖片\n"
            "🟢 統計分佈檢驗[自動]\n"
            "🔴 季節性檢驗[自動]\n\n"
            "[bold #dbac30]說明[/bold #dbac30]\n"
            f"4. '{self.predictor_col}' 分布檢驗\n"
            "檢驗功能：評估數據是否符合常態分布，判斷是否適合用於標準化、Z-Score 等分析。\n"
            "成功/失敗標準：同時滿足以下條件視為常態分布：\n"
            "- KS檢驗 p值 > 0.05（無法拒絕常態假設）\n"
            "- AD統計量 < 臨界值（通過Anderson-Darling常態性檢驗）\n"
            "- 偏度、峰度在合理範圍內（偏度約-1~1，峰度約2.5~3.5）"
        )
        show_step_panel("STATANALYSER", 1, ["分布檢驗[自動]"], panel_content)

        series = pd.to_numeric(self.data[self.predictor_col], errors="coerce").dropna()
        diagnostic_errors: list[str] = []
        skewness: Any = "N/A"
        kurt: Any = "N/A"
        ks_stat: Any = "N/A"
        ks_p: Any = "N/A"
        ad_stat: Any = "N/A"
        ad_critical: Any = "N/A"
        ad_p: Any = None
        is_normal: bool | None = None

        if len(series) > 1:
            mean = float(series.mean())
            std = float(series.std(ddof=1))
            if not math.isfinite(mean) or not math.isfinite(std) or std <= 0.0:
                diagnostic_errors.append(
                    "zero_variance: constant or non-finite series cannot be tested for normality"
                )
            else:
                try:
                    skew_val = float(skew(series))
                    skewness = skew_val if math.isfinite(skew_val) else "N/A"
                except Exception as exc:
                    diagnostic_errors.append(f"skewness:{type(exc).__name__}: {exc}")
                try:
                    # Pearson kurtosis (normal = 3.0) to match documented [2.5, 3.5] range
                    kurt_val = float(kurtosis(series, fisher=False))
                    kurt = kurt_val if math.isfinite(kurt_val) else "N/A"
                except Exception as exc:
                    diagnostic_errors.append(f"kurtosis:{type(exc).__name__}: {exc}")
                try:
                    ks_res = kstest(series, norm.cdf, args=(mean, std))
                    ks_stat = float(ks_res.statistic)
                    ks_p = float(ks_res.pvalue)
                except Exception as exc:
                    diagnostic_errors.append(f"kstest:{type(exc).__name__}: {exc}")
                try:
                    try:
                        ad_result = anderson(series, "norm", method="interpolate")
                        ad_stat = float(ad_result.statistic)
                        ad_p = float(ad_result.pvalue)
                        n_obs = len(series)
                        # Stephens (1974) 5% normal critical value consistent with SciPy table
                        ad_critical = float(
                            0.752 / (1.0 + 0.75 / n_obs + 2.25 / (n_obs * n_obs))
                        )
                    except TypeError:
                        ad_result = anderson(series, "norm")
                        ad_stat = float(ad_result.statistic)
                        ad_critical = float(ad_result.critical_values[2])
                except Exception as exc:
                    ad_stat, ad_critical, ad_p = "N/A", "N/A", None
                    diagnostic_errors.append(f"anderson:{type(exc).__name__}: {exc}")

                numeric_metrics = (ks_p, ad_stat, ad_critical, skewness, kurt)
                if all(
                    isinstance(m, (int, float)) and not isinstance(m, bool) and math.isfinite(float(m))
                    for m in numeric_metrics
                ):
                    ad_passed = (
                        (float(ad_p) > 0.05)
                        if isinstance(ad_p, (int, float)) and math.isfinite(float(ad_p))
                        else (float(ad_stat) < float(ad_critical))
                    )
                    is_normal = bool(
                        float(ks_p) > 0.05
                        and ad_passed
                        and abs(float(skewness)) <= 1.0
                        and 2.5 <= float(kurt) <= 3.5
                    )

        self.results["skewness"] = skewness
        self.results["kurtosis"] = kurt
        self.results["ks_stat"] = ks_stat
        self.results["ks_p"] = ks_p
        self.results["ad_stat"] = ad_stat
        self.results["ad_critical"] = ad_critical
        if ad_p is not None:
            self.results["ad_p"] = ad_p
        self.results["is_normal"] = is_normal
        self.results["diagnostic_errors"] = diagnostic_errors

        df = pd.DataFrame(
            {
                "指標": ["KS統計量", "KS p值", "AD統計量", "AD臨界值", "偏度", "峰度"],
                "數值": [ks_stat, ks_p, ad_stat, ad_critical, skewness, kurt],
            }
        )
        table = Table(title="分布檢驗結果", border_style="#dbac30", show_lines=True)
        for col in df.columns:
            table.add_column(str(col), style="bold white")
        for _, row in df.iterrows():
            table.add_row(*(self._format_metric_cell(v) for v in row))
        console.print(table)

        if is_normal is True:
            normality_label = "是"
        elif is_normal is False:
            normality_label = "否"
        else:
            normality_label = "無法判斷（資料不足或檢定失敗）"
        summary = f"是否近似常態分布：{normality_label}\n"
        suggestions = []
        if is_normal is True:
            suggestions.append(
                "[bold green]資料近似常態分布，適合使用 Z-Score、標準化等方法進行分析。[/bold green]\n你可以直接用均值、標準差等統計量來描述資料，或用 Z-Score 進行異常值檢測。"
            )
        elif is_normal is None:
            suggestions.append(
                "[bold yellow]資料不足或變異數為零，無法完成常態性檢定。[/bold yellow]"
            )
        else:
            if isinstance(skewness, (int, float)) and abs(skewness) > 1:
                suggestions.append(
                    f"[bold yellow]資料偏度較高（偏度={skewness:.2f}），分布不對稱。這在金融數據中常見。\n建議：\n- 可嘗試對數轉換、分位數分析，或觀察資料分布圖。[/bold yellow]"
                )
            if isinstance(kurt, (int, float)) and kurt > 3.5:
                suggestions.append(
                    f"[bold yellow]資料呈現厚尾分佈（峰度={kurt:.2f}），極端值較多。這於金融數據中常見。\n建議：\n- 可嘗試分位數分析、非參數方法，或直接觀察資料分布圖。[/bold yellow]"
                )
            elif isinstance(kurt, (int, float)) and kurt < 2.5:
                suggestions.append(
                    f"[bold yellow]資料呈現平峰分佈（峰度={kurt:.2f}），比常態分布更扁平，極端值較少。這於金融數據中常見。\n建議：\n- 可嘗試分位數分析、非參數方法，或直接觀察資料分布圖。[/bold yellow]"
                )
            if not suggestions:
                suggestions.append(
                    "[bold yellow]非正態分佈，建議分位數分析或觀察資料分布圖。[/bold yellow]"
                )
        summary += "\n".join(suggestions)
        show_info("STATANALYSER", summary)
        return self.results
