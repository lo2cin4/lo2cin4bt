# v2.3.0 核心模組拆分 checklist

依已核准的 Phase 14–20 計劃執行；每一 Phase 完成驗收後才進下一 Phase。

## Release Candidate 結果（2026-08-13）

- [x] Phase 18：Rust engine runtime 拆分及唯一分流
- [x] Phase 19：Rust market-data kernel 拆分及並行回收修正
- [x] Phase 20：Python、Rust serial/parallel、Golden、靜態檢查與前端完整驗收
- [x] 文件、CHANGELOG、報告、memory、evidence manifest 同步

## Phase 14：邊界凍結與舊路徑審計

- [x] 使用者核准進入 Phase 14
- [x] 凍結公開 facade 契約
- [x] 完成 keep／move／delete 消費者審計
- [x] 建立依賴方向及零循環架構閘門
- [x] Phase 14 focused 與 Golden checkpoint

## Phase 15：`app/runtime/runtime.py`

- [ ] data lineage
- [ ] artifact store
- [ ] detail projection 與 registry state
- [ ] run orchestration
- [ ] App runtime checkpoint

## Phase 16：`app/api/payloads.py`

- [ ] strategy display 與 tabular helpers
- [ ] Parameter Matrix
- [ ] WFA
- [ ] AI-readable
- [ ] Payload checkpoint

## Phase 17：`dataloader/market_data_loader.py`

- [ ] retire zero-product-consumer frame paths
- [ ] ingress descriptors
- [ ] provider／execution／reference ingress
- [ ] single-seal bundle coordinator
- [ ] Dataloader checkpoint

## Phase 18：Rust engine runtime

- [ ] bar-time audit 與 workflow window
- [ ] execution identity 與 batch plans
- [ ] typed execution semantics
- [ ] decision bar graph 與 accounting inputs
- [ ] unit-test relocation
- [ ] Engine checkpoint

## Phase 19：Rust market-data kernel

- [ ] contracts 與 manifest validation
- [ ] ingress validation 與 eligibility
- [ ] replay 與 atomic ingress
- [ ] seal 與 recovery
- [ ] Kernel checkpoint

## Phase 20：整體驗收

- [ ] Golden 26/26
- [ ] Python full suite
- [ ] Rust serial 與 parallel gates
- [ ] static／frontend／architecture gates
- [ ] docs／report／memory／phase visibility
