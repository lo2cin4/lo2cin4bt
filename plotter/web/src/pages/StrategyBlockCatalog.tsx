import { useMemo, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { api } from '../api'
import type { Language } from '../i18n'
import { blockTitle, filterBlocks, type StrategyBlock } from './strategyBlocks'

function BlockDetail({ block, zh }: { block: StrategyBlock; zh: boolean }) {
  const [status, setStatus] = useState('')
  const text = JSON.stringify(block.fragment, null, 2)
  async function copy() {
    try {
      await navigator.clipboard.writeText(text)
      setStatus(zh ? '已複製' : 'Copied')
    } catch {
      setStatus(zh ? '請選取上方片段並手動複製。' : 'Select the fragment above to copy manually.')
    }
  }
  return <article key={block.id} style={{ overflowWrap: 'anywhere' }}>
    <h2>{blockTitle(block, zh)}</h2>
    <code>{block.id}</code>
    <p><strong>{block.surface === 'result' ? (zh ? '結果' : 'Result') : (zh ? '位置' : 'Location')}</strong>　{block.path}</p>
    {!!block.usage_sites?.length && <p>{block.usage_sites.join(' · ')}</p>}
    {block.description && <p>{block.description}</p>}
    {block.surface === 'template' && <p>{zh ? '請參考內置範例，將自訂設定另存至 workspace/runs/。' : 'Refer to this built-in example and save custom configs under workspace/runs/.'}</p>}
    {block.fields && <p>{block.fields.join(' · ')}</p>}
    {text !== undefined && <>
      <textarea className="text-input" spellCheck={false} readOnly aria-label={zh ? 'JSON 片段' : 'JSON fragment'}
        value={text} rows={Math.min(8, text.split('\n').length)} onFocus={event => event.target.select()} />
      <div className="run-workbench-actions">
        <button type="button" className="secondary-button" onClick={() => void copy()}>{zh ? '複製 JSON 片段' : 'Copy JSON fragment'}</button>
        <span role="status">{status}</span>
      </div>
      <p className="muted">{zh ? '貼到自訂設定的指定位置，調整欄位後驗證完整設定。' : 'Paste at the indicated location in a custom config, adapt the fields and run preflight.'}</p>
    </>}
    {block.params_schema && <details className="run-tracking">
      <summary>{zh ? '參數與可用時間' : 'Parameters and availability'}</summary>
      <p>{block.availability} · {block.earliest_trade}</p>
      {block.warnings?.map(warning => <p key={warning}>{warning}</p>)}
      <pre style={{ whiteSpace: 'pre-wrap', maxHeight: 200, overflow: 'auto' }}>{JSON.stringify(block.params_schema, null, 2)}</pre>
    </details>}
  </article>
}

export function StrategyBlockCatalog({ language }: { language: Language }) {
  const zh = language === 'zh-Hant'
  const [open, setOpen] = useState(false)
  const [search, setSearch] = useState('')
  const [surface, setSurface] = useState('')
  const [selected, setSelected] = useState('indicator.formula')
  const { data, isError, refetch } = useQuery({
    queryKey: ['strategy-capabilities'],
    queryFn: api.strategyCapabilities,
    enabled: open,
    staleTime: Infinity,
  })
  const blocks = useMemo(() => filterBlocks(data?.building_blocks ?? [], search, surface), [data, search, surface])
  const current = blocks.find(block => block.id === selected) ?? blocks[0]
  const title = zh ? '策略積木' : 'Strategy building blocks'
  const searchLabel = zh ? '搜尋名稱、欄位或用途' : 'Search by name, field or use'
  return <details className="run-tracking" onToggle={event => setOpen(event.currentTarget.open)}>
    <summary style={{ color: 'var(--gold)' }}>{title}</summary>
    {open && (isError || (data && !data.building_blocks) ?
      <p role="alert">{zh ? '無法載入策略積木。' : 'Catalog unavailable.'} <button type="button" className="ghost-button" onClick={() => void refetch()}>{zh ? '重試' : 'Retry'}</button></p>
      : !data ? <p role="status">{zh ? '載入中…' : 'Loading…'}</p> :
      <div className="run-editor" style={{ paddingBottom: 10 }}>
        <div className="selector-toolbar">
          <div className="selector-search"><input type="search" className="text-input" value={search}
            placeholder={searchLabel} aria-label={searchLabel} onChange={e => { setSelected(''); setSearch(e.target.value) }} /></div>
          <select className="text-input" aria-label={zh ? '分類' : 'Category'} value={surface}
            onChange={e => { setSelected(''); setSurface(e.target.value) }}>
            <option value="">{zh ? '全部' : 'All'}</option>
            <option value="operation">{zh ? '運算' : 'Operations'}</option>
            <option value="configuration">{zh ? '設定' : 'Configuration'}</option>
            <option value="template">{zh ? '範例' : 'Templates'}</option>
            <option value="result">{zh ? '結果分析' : 'Diagnostics'}</option>
          </select>
          <span role="status">{blocks.length} / {data.building_blocks.length}</span>
        </div>
        {current ? <>
          <select size={Math.min(5, Math.max(2, blocks.length))} className="text-input" style={{ width: '100%', margin: '8px 0' }}
            aria-label={title} value={current.id} onChange={e => setSelected(e.target.value)}>
            {blocks.map(block => <option key={block.id} value={block.id}>{blockTitle(block, zh)} · {block.id}</option>)}
          </select>
          <BlockDetail key={current.id} block={current} zh={zh} />
        </> : <p>{zh ? '找不到相符的積木。' : 'No matching blocks.'}</p>}
        <details className="run-tracking">
          <summary>{zh ? '資料來源與帳戶支援範圍' : 'Data sources and account support'}</summary>
          <p>{Object.keys(data.connectors).join(' · ')}</p>
          {data.output_combinations.map((row, i) => <p key={i} style={{ overflowWrap: 'anywhere' }}>
            <strong>{row.account_models.join(', ')}</strong> · {row.materialization}<br />
            {row.workflow_ids.join(', ')} · {row.profile_ids.join(', ')}
          </p>)}
        </details>
      </div>)}
  </details>
}
