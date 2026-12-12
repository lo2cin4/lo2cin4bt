import type { AppApiError } from '../api'
import { useCopy, type CopyKey, type Language } from '../i18n'

export function unsupportedConfigMessage(error: AppApiError, language: Language) {
  switch (error.code) {
    case 'unsupported_extension':
      return language === 'zh-Hant'
        ? 'v2.4.0 已停用舊版指標擴充。請改用純 Rust 公式指標，在設定內直接填寫公式，或將公式儲存至 workspace/indicators/custom/*.json。'
        : error.detail
    case 'unsupported_wfa':
      return language === 'zh-Hant'
        ? '純 Rust 版 v2.4.0 不支援 Optuna 或穩健分群。請改用滾動式或錨定式前向分析（WFA），以網格搜尋參數。'
        : error.detail
    case 'unsupported_workflow':
      return language === 'zh-Hant' ? '此流程已停用。請選擇回測或前向分析（WFA）設定。' : error.detail
  }
}

const runCenterCopy = {
  en: {
    'runCenter.clearFilters': 'Clear filters',
    'runCenter.configs': 'Strategy configs',
    'runCenter.category': 'Config category',
    'runCenter.selection': 'Selection actions',
    'runCenter.module': 'Run module',
    'runCenter.filter.all': 'All',
    'runCenter.filter.builtin': 'Built-in',
    'runCenter.filter.custom': 'Custom',
    'runCenter.filter.selected': 'Selected',
    'runCenter.clearSearch': 'Clear search',
    'runCenter.selectVisible': 'Select all visible configs',
    'runCenter.selectAll': 'Select all',
    'runCenter.invertSelection': 'Invert selection',
    'runCenter.clearSelection': 'Clear selection',
    'runCenter.noMatching': 'No configs match the search.',
    'runCenter.workbench': 'Execution workbench',
    'runCenter.workbenchHint': 'Select one config to review or edit its parameters, or select several to run a batch.',
    'runCenter.recommended': 'Suggested example',
    'runCenter.editOneHint': 'Select one backtest config to edit its parameters.',
    'runCenter.wfaEditHint': 'WFA configs run with their saved parameters.',
    'runCenter.removeSelection': 'Remove',
    'runCenter.editConfig': 'Edit parameters',
    'runCenter.discardDraft': 'Discard unsaved parameter changes?',
    'runCenter.configJson': 'Strategy config JSON',
    'runCenter.preflight': 'Preflight',
    'runCenter.preflightPassed': 'Static preflight passed. Data checks are pending.',
    'runCenter.saveConfig': 'Save',
    'runCenter.savedConfig': 'Saved. Previous file:',
    'runCenter.closeEditor': 'Close editor',
    'runCenter.details': 'Run details',
    'runCenter.engineReady': 'Pure Rust engine ready',
    'runCenter.engineLoading': 'Connecting to the Rust engine',
    'runCenter.engineUnavailable': 'Rust engine unavailable',
    'runCenter.stop': 'Stop',
    'runCenter.stopAgain': 'Click again to confirm stop',
    'runCenter.stopWarning': 'Confirm within three seconds. Unsealed artifacts will be cleaned up.',
    'runCenter.stoppingSafe': 'Stopping processes safely and cleaning temporary files…',
    'runCenter.waited': 'Waiting',
    'runCenter.finishedCount': 'Finished',
    'runCenter.elapsed': 'Elapsed',
    'runCenter.batchProgress': 'Batch progress',
    'runCenter.jobProgress': 'Job stage progress',
    'runCenter.queuePosition': 'Queued',
    'runCenter.jobLog': 'Log',
    'runCenter.staleJob': 'No update for over three minutes',
    'runCenter.refreshRetry': 'Progress could not refresh. Retrying.',
    'runCenter.title': 'Run Center',
    'runCenter.searchConfig': 'Search config...',
    'runCenter.openWorkspace': 'Open Config Folder',
    'runCenter.openOutput': 'Open Output Folder',
    'runCenter.unableConfigs': 'Unable to load run-center configs.',
    'runCenter.runBacktestBatch': 'Run Backtest Batch',
    'runCenter.runWfaBatch': 'Run Walk-Forward Batch',
    'runCenter.runningJobs': 'Running Jobs',
    'runCenter.noTrackedBatches': 'No tracked or active batches right now.',
    'runCenter.noLogsYet': 'No logs yet.',
    'runCenter.batchResults': 'Batch Results',
    'runCenter.openMetrics': 'Open Metrics',
    'runCenter.openWalkForward': 'Open Walk-Forward',
  },
  'zh-Hant': {
    'runCenter.clearFilters': '清除篩選',
    'runCenter.configs': '策略設定檔',
    'runCenter.category': '設定分類',
    'runCenter.selection': '選取操作',
    'runCenter.module': '執行模組',
    'runCenter.filter.all': '全部',
    'runCenter.filter.builtin': '內置',
    'runCenter.filter.custom': '自訂',
    'runCenter.filter.selected': '已選',
    'runCenter.clearSearch': '清除搜尋',
    'runCenter.selectVisible': '全選目前清單',
    'runCenter.selectAll': '全選',
    'runCenter.invertSelection': '反選',
    'runCenter.clearSelection': '清除',
    'runCenter.noMatching': '沒有符合搜尋的設定檔。',
    'runCenter.workbench': '執行工作台',
    'runCenter.workbenchHint': '從左側點選一份設定檢視或編輯參數，或勾選多份批次執行。',
    'runCenter.recommended': '推薦範例',
    'runCenter.editOneHint': '單選一份回測設定即可編輯參數。',
    'runCenter.wfaEditHint': '前向分析使用已儲存的參數執行。',
    'runCenter.removeSelection': '移除',
    'runCenter.editConfig': '編輯設定參數',
    'runCenter.discardDraft': '要放棄未儲存的參數修改嗎？',
    'runCenter.configJson': '策略設定 JSON',
    'runCenter.preflight': '預檢',
    'runCenter.preflightPassed': '設定通過靜態預檢，資料仍待核對。',
    'runCenter.saveConfig': '儲存',
    'runCenter.savedConfig': '已儲存。原檔恢復位置',
    'runCenter.closeEditor': '關閉編輯器',
    'runCenter.details': '執行詳情',
    'runCenter.engineReady': '純 Rust 引擎已就緒',
    'runCenter.engineLoading': '正在連線至 Rust 引擎',
    'runCenter.engineUnavailable': 'Rust 引擎暫時無法使用',
    'runCenter.stop': '停止',
    'runCenter.stopAgain': '再按一次確認停止',
    'runCenter.stopWarning': '三秒內再按一次確認。未封存的暫存檔將清理。',
    'runCenter.stoppingSafe': '正在安全終止程序與清理暫存…',
    'runCenter.waited': '已等待',
    'runCenter.finishedCount': '已完成',
    'runCenter.elapsed': '已耗時',
    'runCenter.batchProgress': '批次進度',
    'runCenter.jobProgress': '子任務階段進度',
    'runCenter.queuePosition': '排隊中',
    'runCenter.jobLog': '日誌',
    'runCenter.staleJob': '超過三分鐘無更新',
    'runCenter.refreshRetry': '暫時未能更新進度，正在重試。',
    'runCenter.title': '執行中心',
    'runCenter.searchConfig': '搜尋設定...',
    'runCenter.openWorkspace': '開啟設定資料夾',
    'runCenter.openOutput': '開啟輸出資料夾',
    'runCenter.unableConfigs': '無法載入執行中心設定。',
    'runCenter.runBacktestBatch': '執行回測批次',
    'runCenter.runWfaBatch': '執行前向分析 (WFA) 批次',
    'runCenter.runningJobs': '執行中的工作',
    'runCenter.noTrackedBatches': '目前沒有追蹤中或執行中的批次。',
    'runCenter.noLogsYet': '尚未有日誌。',
    'runCenter.batchResults': '批次結果',
    'runCenter.openMetrics': '開啟策略表現',
    'runCenter.openWalkForward': '開啟前向分析 (WFA)',
  },
} satisfies Record<Language, Record<string, string>>

type RunCenterKey = keyof typeof runCenterCopy.en

export function useRunCenterCopy(language: Language) {
  const sharedCopy = useCopy(language)
  return (key: RunCenterKey | CopyKey) => key.startsWith('runCenter.')
    ? runCenterCopy[language][key as RunCenterKey]
    : sharedCopy(key as CopyKey)
}
