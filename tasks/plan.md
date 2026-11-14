# lo2cin4bt 2.3.0 核心模組拆分執行計劃

> 本文件是 2026-08 核心模組拆分的歷史計劃與當時紀錄。下列完成宣告和測試數字只描述當時範圍，不能作為現行候選或整個產品的交付驗收證明；未勾選項保留原狀。現行版本與使用限制請參閱 [README](../README.md) 和 [更新紀錄](../docs/CHANGELOG.md)。

狀態：`phases_14_20_completed_release_candidate_passed`

## 完成狀態（2026-08-13）

Phases 14–20 已全部完成。Phase 18 將 Rust 執行核心拆成職責模組並修正路由重疊；Phase 19 將 MDBv3 資料核心拆成合約、驗證、資格映射、重播、封存與回收模組，並修正 Windows 並行暫存回收競態；Phase 20 完成全專案發佈驗收。

最終閘門：Python 1344 passed / 2 skipped / 0 xfailed；Rust 完整 serial 與 parallel 全綠；Golden 26/26；Ruff、mypy、cargo fmt/check/clippy、前端 TypeScript/Vite、架構及退休接口掃描全綠。

## 結果

把五個大型核心檔案拆成高內聚、單向依賴的內部模組，同時保持公開入口、錯誤、hash、排序、single/batch 結果及 26 個 Golden Test 完全不變。

完整基線、目標結構與風險見：

`docs/architecture/v2.3.0-core-module-decomposition-plan.zh-Hant.md`

## 架構決定

- facade 名稱與參數保持不變；新內部模組不可反向匯入 facade。
- 先做 consumer audit；沒有產品消費者的舊路徑應刪除，不應搬家。
- route classifier、logical hash、MDBv3 seal/replay 各維持單一 authority。
- 一個 task 通常改 1–5 個檔案；每 2–3 個 task 設 checkpoint。
- 行數只是警報；大量 wrapper、re-export、`include!` 或複製邏輯不算拆分。

## Task list

### Phase 14：邊界凍結與舊路徑審計

- [ ] 14.1 鎖定五個 facade 的公開介面、錯誤與 side effects。
- [ ] 14.2 為 loader 舊 frame/provider 路徑與 private helpers 建立 keep/move/delete 表。
- [ ] 14.3 加入內部模組不得反向依賴 facade 的架構 gate。

Checkpoint：Golden 26、Python/Rust focused gates 全綠；使用者核准進 Phase 15。

### Phase 15：App runtime

- [x] 15.1 抽出 `data_lineage.py`。
- [x] 15.2 抽出 `artifact_store.py`。
- [x] 15.3 抽出 `detail_projection.py` 與 `registry_state.py`。
- [x] 15.4 最後抽出 `run_orchestration.py`，保留 `AppRuntimeService` facade。

Checkpoint：app runtime/detail/result recovery tests、Ruff、mypy、Golden 全綠。

### Phase 16：API payloads

- [x] 16.1 抽出共用 `strategy_display.py` 與 `tabular.py`。
- [x] 16.2 抽出 Parameter Matrix payload。
- [x] 16.3 抽出 WFA payload。
- [x] 16.4 抽出 AI-readable payload，保留 `AppPayloadService` facade。

Checkpoint：payload/AI/WFA/metrics contract tests、frontend build、Golden 全綠。

### Phase 17：Dataloader

- [x] 17.1 完成正式／測試 consumer audit，刪除不再使用的 frame 路徑。
- [x] 17.2 抽出 ingress descriptor 與 metadata budget。
- [x] 17.3 抽出 provider/execution/reference ingress。
- [x] 17.4 建立只負責單次 Rust atomic seal 的 bundle coordinator。

Checkpoint：loader/provider/atomic/R2 tests、Ruff、mypy、Golden 全綠。

### Phase 18：Rust engine runtime

- [ ] 18.1 抽出 bar-time audit 與 workflow window。
- [ ] 18.2 抽出 execution identity 與 batch plan/cache。
- [ ] 18.3 按執行語義抽出 position/calendar/rank-signal executors；分類仍只在 `runtime_route.rs`。
- [ ] 18.4 抽出 decision bar graph 與 accounting input projection。
- [ ] 18.5 最後移動同檔 unit tests；不得把移測試計作產品複雜度改善。

Checkpoint：Rust lib/service/source-domain/dynamic/Golden、fmt/check/clippy 全綠。

### Phase 19：Rust market data kernel

- [ ] 19.1 抽出 typed contracts 與 manifest validation。
- [ ] 19.2 抽出 ingress validation 與 eligibility。
- [ ] 19.3 抽出 replay 與 atomic ingress。
- [ ] 19.4 抽出 seal 與 recovery，維持 zero-publish/cancel/tamper/bounds。

Checkpoint：atomic/R1/R2/replay/5-year observer/service/Golden 全綠。

### Phase 20：完整驗收

- [ ] Python full suite 零 unexpected fail/xpass。
- [ ] Rust full serial 與 parallel gate 全綠。
- [ ] Golden 26/26。
- [ ] Ruff、mypy、fmt、check、clippy、frontend、dependency/retired-name scans 全綠。
- [ ] 更新 runtime architecture、CHANGELOG、phase visibility、report、memory、manifest。

## 風險

| 風險 | 處理 |
|---|---|
| 搬動時改變 side effect 順序 | leaf-first、每群責任獨立測試 |
| wrapper 增生 | private 測試改測正式模組，只保留公開 facade |
| Rust 循環依賴 | typed contracts 先抽；executor 只向下依賴 |
| 一次 RUN 太多 | task focused、phase checkpoint、Phase 20 才 full suite |
| dirty worktree 重疊 | 小 patch、顯式 manifest、禁止 reset/overwrite |

## 核准

這是規劃輸出，不是產品修改。開始 Phase 14 前需使用者／PM 核准。

## 驗證命令組

後續每個 task 只跑其 focused 命令；每個 Phase checkpoint 才加 Golden 與該範圍較完整的 gate。

- `V-APP-RUNTIME`：`uv run --locked --exact --group dev python -m pytest tests/test_app_runtime_smoke.py tests/test_runtime_time_consumer_cutover.py tests/test_backtest_detail_contract.py tests/test_result_contract_recovery.py -q`
- `V-PAYLOAD`：`uv run --locked --exact --group dev python -m pytest tests/test_app_api_payloads.py tests/test_ai_readable_output.py tests/test_metrics_contract_payload.py -q`
- `V-LOADER`：`uv run --locked --exact --group dev python -m pytest tests/test_dataloader_market_data_loader.py tests/test_v230_loader_reference_single_seal_cutover_red.py tests/test_v230_phase2_provider_authority.py -q`
- `V-ENGINE`：在 `rust/lo2cin4bt_core` 執行 `cargo test --locked --lib -j 1`、`cargo test --locked --test v230_phase2_engine_request_v3_service_contract -j 1 -- --test-threads=1`、`cargo test --locked --test v230_phase4_source_domain_computed_fields_red -j 1 -- --test-threads=1`。
- `V-KERNEL`：在 `rust/lo2cin4bt_core` 執行 atomic/R1/R2 focused integration tests、`cargo test --locked --lib runtime_market_data_view::tests -j 1` 與 service gate。
- `V-GOLDEN`：`uv run --locked --exact --group dev python -m pytest -m golden -q`，預期 26/26。
- `V-STATIC-PY`：targeted Ruff check/format、mypy、`git diff --check`。
- `V-STATIC-RS`：`cargo fmt --all -- --check`、`cargo check --locked -j 1`、`cargo clippy --locked --lib -j 1 -- -D warnings`、`git diff --check`。

## 可執行 task cards

| Task | 說明與驗收 | 依賴 | 可能改動檔案 | 規模 | 驗證 |
|---|---|---|---|---|---|
| 14.1 | 凍結五個 facade 的 import、signature、error code、排序與 side effect；不得改產品碼 | 無 | 2–4 個 architecture/contract tests | M | focused public contract tests + `V-GOLDEN` |
| 14.2 | 建立 keep/move/delete 表；正式 consumer 與 test-only consumer 分列；所有 delete 項有證據 | 14.1 | 1 份 evidence 表＋最多 2 個 audit tests | S | exact `rg` consumer scan + provider authority tests |
| 14.3 | 鎖定內部模組不可匯入 facade；現有 Python graph 零 SCC 必須維持 | 14.1 | 1 個 architecture test | S | architecture gate + `V-STATIC-PY` |
| 15.1 | lineage/provenance/audit 移到 `data_lineage.py`；輸出 JSON 完全一致 | Phase 14 | `runtime.py`、新模組、1–2 tests | M | `V-APP-RUNTIME` + `V-STATIC-PY` |
| 15.2 | managed paths、snapshot、manifest、freeze 移到 `artifact_store.py`；寫入順序與檔名不變 | 15.1 | `runtime.py`、新模組、1–2 tests | M | `V-APP-RUNTIME` + artifact contract tests |
| 15.3 | chart/detail projection 移到 `detail_projection.py`；payload bytes/schema 不漂移 | 15.2 | `runtime.py`、新模組、1–2 tests | M | detail/result recovery tests + `V-STATIC-PY` |
| 15.4 | registry/config/stage/failure state 移到 `registry_state.py`；狀態轉換不變 | 15.3 | `runtime.py`、新模組、1–2 tests | M | app runtime smoke + scheduler tests |
| 15.5 | 三種 run pipeline 移到 `run_orchestration.py`；facade 只組裝依賴 | 15.4 | `runtime.py`、新模組、2 tests | M | `V-APP-RUNTIME` + `V-GOLDEN` |
| 16.1 | 純 table/number helper 移到 `payloads/tabular.py`；禁止回匯 facade | Phase 15 | `payloads.py`、新模組、1 test | S | `V-PAYLOAD` + `V-STATIC-PY` |
| 16.2 | strategy identity/rule/cost/risk rendering 移到 `strategy_display.py`；所有 label snapshot 不變 | 16.1 | `payloads.py`、新模組、1–2 tests | M | payload/strategy identity tests |
| 16.3 | Parameter Matrix 產生器移到 `parameter_matrix.py`；candidate 順序與 annotations 不變 | 16.2 | `payloads.py`、新模組、1–2 tests | M | matrix/payload tests |
| 16.4 | WFA dashboard 與 window/budget metadata 移到 `wfa.py`；WFA source refs 不變 | 16.3 | `payloads.py`、新模組、1–2 tests | M | WFA/payload tests |
| 16.5 | AI-readable 產生器移到 `ai_readable.py`；field limits、profiles、index 不變 | 16.4 | `payloads.py`、新模組、1–2 tests | M | `V-PAYLOAD` + frontend build + `V-GOLDEN` |
| 17.1 | 刪除已證明無產品 consumer 的 frame route；正式 connector tests 改測唯一入口 | Phase 16 | loader、connectors、最多 3 tests | M | provider authority + `V-LOADER` |
| 17.2 | capability/root/hash/metadata budget 移到 `ingress_descriptors.py` | 17.1 | loader、新模組、1–2 tests | M | atomic handoff tests + `V-STATIC-PY` |
| 17.3 | provider authority/dispatch 移到 `provider_ingress.py`；provider_id 仍只對一 connector | 17.2 | loader、新模組、1–2 tests | M | provider certification/authority tests |
| 17.4 | execution 與 reference descriptor 分別移到兩個模組；Python 不做 reference 對齊 | 17.3 | loader、2 新模組、1–2 tests | M | loader single-seal/R2 tests |
| 17.5 | `bundle_loader.py` 只協調一次 Rust atomic seal；`load_bundle()` 保持 public facade | 17.4 | loader、新模組、1–2 tests | M | `V-LOADER` + atomic tests + `V-GOLDEN` |
| 18.1 | bar-time prepare/audit 移到 `bar_time_audit.rs`；audit hash/evidence 不變 | Phase 17 | engine runtime、新模組、1 test | M | `V-ENGINE` + `V-STATIC-RS` |
| 18.2 | history/evaluation slicing 移到 `workflow_window.rs`；warmup 不交易不計費 | 18.1 | engine runtime、新模組、1 test | M | service window tests |
| 18.3 | identity attach/binding 移到 `execution_identity.rs`；batch preflight 在任何 I/O 前 | 18.2 | engine runtime、新模組、1 test | M | service/R1 identity tests |
| 18.4 | source-domain cache 與 batch plan 移到 `batch_plans.rs`；相同 plan 一次、不同 plan 隔離 | 18.3 | engine runtime、新模組、1 test | M | source-domain 11-case gate |
| 18.5 | position decision execution 移到 `position_decision.rs`；long/short/flat/no-action/cost 不變 | 18.4 | engine runtime、新模組、1 test | M | dynamic target and Golden tests |
| 18.6 | calendar/reset/rank-signal 按執行語義拆 2–3 個模組；route classification 不複製 | 18.5 | engine runtime、最多 3 新模組、1 test | M | `V-ENGINE` + route exclusivity tests |
| 18.7 | decision bar graph 與 accounting input projection 分開；timeline/session evidence 不變 | 18.6 | engine runtime、2 新模組、1 test | M | Rust lib/accounting/Golden tests |
| 18.8 | unit tests 移到子模組；不增加 production wrappers | 18.7 | engine runtime、tests module | S | `V-ENGINE` + `V-STATIC-RS` + `V-GOLDEN` |
| 19.1 | v3 contracts 移到 `contracts.rs`；lib.rs public exports不變 | Phase 18 | kernel、新模組、lib.rs、1 test | M | atomic/R1/R2 compile and schema tests |
| 19.2 | manifest closed validation/hash rules 移到 `manifest_validation.rs` | 19.1 | kernel、新模組、1 test | M | tamper/reseal tests |
| 19.3 | execution/reference ingress validation 移到 `ingress_validation.rs` | 19.2 | kernel、新模組、1 test | M | Phase1/reference ingress tests |
| 19.4 | cutoff/freshness/mapping 移到 `eligibility.rs`；null/no-carry與 O(n) observer 不變 | 19.3 | kernel、新模組、1 test | M | R2 + 5-year observer |
| 19.5 | verified batch replay/evidence 移到 `replay.rs`；post-replay file open 維持 0 | 19.4 | kernel、新模組、1 test | M | replay/runtime view tests |
| 19.6 | atomic descriptor staging 與 seal/write 分開；zero-publish/cancel/size bounds 不變 | 19.5 | kernel、2 新模組、1 test | M | atomic tests + `V-STATIC-RS` |
| 19.7 | scratch/interrupted seal recovery 移到 `recovery.rs`；parallel race gate 必須通過 | 19.6 | kernel、新模組、1 test | M | recovery/parallel tests + `V-KERNEL` + `V-GOLDEN` |
| 20.1 | 完整 Python/Rust/Golden/frontend/static/architecture 驗收 | Phase 19 | tests/evidence only | M | 全部 release gates |
| 20.2 | 同步 runtime architecture、CHANGELOG、phase visibility、report/memory/manifest | 20.1 | docs/reports/evidence | M | docs links/JSON/YAML/HTML parse + skill validators |
