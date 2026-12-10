import fs from 'node:fs/promises'
import path from 'node:path'
import process from 'node:process'
import { fileURLToPath } from 'node:url'
import { stripVTControlCharacters } from 'node:util'

const scriptDir = path.dirname(fileURLToPath(import.meta.url))
const repoRoot = path.resolve(scriptDir, '..')

function argument(name) {
  const index = process.argv.indexOf(name)
  if (index < 0 || index + 1 >= process.argv.length) {
    throw new Error(`Missing required argument: ${name}`)
  }
  return process.argv[index + 1]
}

function optionalArgument(name, fallback) {
  return process.argv.includes(name) ? argument(name) : fallback
}

function routeUrl(baseUrl, route, runId, backtestId, mosaic) {
  const query = new URLSearchParams({
    runId,
    captureMosaic: mosaic ? '1' : '0',
    captureScreenshot: '1',
  })
  if (backtestId) query.set('backtestId', backtestId)
  const pathname = route === 'overview'
    ? '/metrics'
    : route === 'parameter_matrix'
      ? '/metrics/parameter-matrix'
      : '/metrics/backtests'
  return `${baseUrl}${pathname}?${query.toString()}`
}

async function waitForCaptureReady(page, sectionIds) {
  await page.waitForFunction((ids) => ids.every((id) => {
    const element = document.querySelector(`[data-screenshot-section="${id}"]`)
    return element?.checkVisibility() && element.getBoundingClientRect().height > 0
      && !element.querySelector('.chart-loading,.page-loading,.inline-loading')
      && Array.from(element.querySelectorAll('.js-plotly-plot')).every(plot => Array.isArray(plot.data))
  }), sectionIds, { timeout: 30_000 })
}

async function loadCapturePlan(filename, runId, backtestId) {
  const plan = JSON.parse(await fs.readFile(path.resolve(filename), 'utf8'))
  const contract = JSON.parse(await fs.readFile(path.join(repoRoot, 'app/contracts/perpetual-screenshot-bundle-v1.contract.json'), 'utf8'))
  if (plan.schema_version !== contract.plan_schema_version || plan.contract_schema_version !== contract.schema_version
    || plan.runner_result_schema_version !== contract.runner_result_schema_version || plan.result_type !== 'usdt_perpetual'
    || plan.run_id !== runId || plan.backtest_id !== backtestId || !['full','summary_only'].includes(plan.result_materialization)) {
    throw new Error('Capture plan schema or selected candidate identity differs')
  }
  const expected = contract.captures.filter(item=>item.materializations.includes(plan.result_materialization))
  if (!Array.isArray(plan.captures) || plan.captures.length !== expected.length || plan.captures.some((item,index)=>
    !item || item.filename !== expected[index].filename || item.route !== expected[index].route
    || item.required !== expected[index].required || JSON.stringify(item.sections) !== JSON.stringify(expected[index].sections))) {
    throw new Error('Capture plan sections differ from the selected contract')
  }
  return {...plan,captures:expected}
}

// Executed in the browser: never infer state from titles or strategy names.
function nativeCaptureStatus({runId,backtestId,sectionId}) {
  const roots = document.querySelectorAll('[data-capture-run-id][data-capture-candidate-id]')
  if (!roots.length) return false
  if (roots.length !== 1) return {state:'error',reason:'capture_root_not_unique'}
  const root = roots[0]
  if (root.getAttribute('data-capture-run-id') !== runId || root.getAttribute('data-capture-candidate-id') !== backtestId) {
    return {state:'error',reason:'capture_root_identity_mismatch'}
  }
  const sections = document.querySelectorAll(`[data-screenshot-section="${sectionId}"]`)
  if (!sections.length) return false
  if (sections.length !== 1 || !root.contains(sections[0])) return {state:'error',reason:'capture_section_not_unique_or_outside_root'}
  const section = sections[0]
  const state = section.getAttribute('data-capture-state')
  const reason = section.getAttribute('data-capture-reason') || ''
  if (state === 'loading') return false
  if (state === 'unavailable') return reason.trim() ? {state,reason} : {state:'error',reason:'unavailable_without_reason'}
  if (state !== 'ready') return {state:'error',reason:reason || 'capture_invalid_or_error_state'}
  const bounds = section.getBoundingClientRect()
  if (!section.checkVisibility() || bounds.width <= 0 || bounds.height <= 0 || section.querySelector('.chart-loading,.page-loading')
    || !Array.from(section.querySelectorAll('.js-plotly-plot')).every(plot=>Array.isArray(plot.data))) return false
  return {state:'ready'}
}

async function waitForNativeCapture(page, plan, capture) {
  const state = await page.waitForFunction(nativeCaptureStatus,
    {runId:plan.run_id,backtestId:plan.backtest_id,sectionId:capture.sections[0]}, {timeout:30_000})
  try {
    const result = await state.jsonValue()
    if (result.state === 'error') throw new Error(`Native capture failed: ${result.reason}`)
    return result
  } finally { await state.dispose() }
}

async function captureSectionGroup(page, sectionIds, outputPath, verifyNative) {
  if (verifyNative) await verifyNative()
  else await waitForCaptureReady(page, sectionIds)
  if (sectionIds.length !== 1) {
    throw new Error('Every screenshot output must map to one explicit section container')
  }
  const locator = page.locator(`[data-screenshot-section="${sectionIds[0]}"]`)
  if (await locator.count() !== 1) {
    throw new Error(`Expected exactly one screenshot section: ${sectionIds[0]}`)
  }

  const originalViewport = page.viewportSize()
  if (!originalViewport) {
    throw new Error('Screenshot capture requires an explicit viewport')
  }

  // Chromium otherwise tiles elements taller than the viewport. Fixed and
  // translucent layers are recomposited for every tile, leaving visible bands.
  const measuredHeight = await locator.evaluate((element) => Math.ceil(Math.max(
    element.getBoundingClientRect().height,
    element.scrollHeight,
  )))
  const captureHeight = measuredHeight + 64
  if (captureHeight > 32_000) {
    throw new Error(`Screenshot section is too tall for a single render pass: ${measuredHeight}px`)
  }

  try {
    if (captureHeight > originalViewport.height) {
      await page.setViewportSize({ width: originalViewport.width, height: captureHeight })
      await page.waitForTimeout(100)
    }
    if (verifyNative) await verifyNative()
    try {
      await fs.lstat(outputPath)
      throw new Error(`Screenshot output already exists: ${outputPath}`)
    } catch (error) { if (error.code !== 'ENOENT') throw error }
    await locator.screenshot({ path: outputPath, animations: 'disabled' })
    if (verifyNative) await verifyNative()
  } finally {
    if (page.viewportSize()?.height !== originalViewport.height) {
      await page.setViewportSize(originalViewport)
    }
  }
}

async function launchCaptureBrowser() {
  let chromium
  try {
    ({ chromium } = await import('../plotter/web/node_modules/playwright/index.mjs'))
  } catch (error) {
    if (error.code !== 'ERR_MODULE_NOT_FOUND') throw error
    throw new Error('Playwright is required for screenshot capture. Install the frontend dependencies in plotter/web.')
  }

  const installs = process.platform === 'win32'
    ? [process.env.ProgramFiles, process.env['ProgramFiles(x86)'], process.env.LOCALAPPDATA].filter(Boolean)
    : []
  const executables = [process.env.LO2CIN4BT_CHROME_PATH,
    ...installs.map(directory => path.join(directory, 'Google/Chrome/Application/chrome.exe')),
    ...installs.map(directory => path.join(directory, 'Microsoft/Edge/Application/msedge.exe')),
  ].filter(Boolean)
  const options = []
  for (const executablePath of new Set(executables)) {
    try {
      await fs.access(executablePath)
      options.push({ executablePath })
    } catch (error) {
      if (error.code !== 'ENOENT' && error.code !== 'ENOTDIR') throw error
    }
  }
  options.push({}) // Playwright-managed Chromium.
  let detail
  for (const option of options) {
    try {
      return await chromium.launch({ headless: true, ...option })
    } catch (error) {
      detail ??= error.message.split('\n')[0]
    }
  }
  throw new Error(`Could not launch a browser for screenshot capture. Install Chrome, Edge or Playwright Chromium, or set LO2CIN4BT_CHROME_PATH to a Chromium executable. ${detail}`)
}

async function main() {
  const baseUrl = argument('--base-url').replace(/\/$/, '')
  const runId = argument('--run-id')
  const backtestId = argument('--backtest-id')
  const outputDir = path.resolve(argument('--output-dir'))
  const mosaic = argument('--mosaic') === 'true'
  const plan = process.argv.includes('--capture-plan') ? await loadCapturePlan(argument('--capture-plan'),runId,backtestId) : null
  const contractPath = path.join(repoRoot, 'app', 'contracts', 'screenshot-bundle-v1.contract.json')
  const contract = plan || JSON.parse(await fs.readFile(contractPath, 'utf8'))
  const resultType = optionalArgument('--result-type', 'portfolio')
  const captures = contract.captures.filter(item => !item.result_types || item.result_types.includes(resultType))
  await fs.mkdir(outputDir, { recursive: true })
  const browser = await launchCaptureBrowser()
  const captured = []
  const skipped = []
  try {
    const context = await browser.newContext({ viewport: { width: 1920, height: 1080 }, deviceScaleFactor: 1 })
    const page = await context.newPage()
    let activeRoute = ''
    for (const capture of captures) {
      if (capture.route !== activeRoute) {
        await page.goto(routeUrl(baseUrl, capture.route, runId, backtestId, mosaic), { waitUntil: 'domcontentloaded', timeout: 30_000 })
        // A fixed titlebar can overlap a section when Chromium scrolls it into view.
        await page.addStyleTag({ content: '.workbench-chrome { visibility: hidden }' })
        activeRoute = capture.route
      }
      const outputPath = path.join(outputDir, capture.filename)
      try {
        if (plan) {
          const state = await waitForNativeCapture(page,plan,capture)
          if (state.state === 'unavailable') {
            if (capture.required) throw new Error(`Required native capture unavailable: ${capture.filename}: ${state.reason}`)
            skipped.push({filename:capture.filename,state:'unavailable',reason:state.reason})
            continue
          }
        }
        const verifyNative = plan ? async()=>{
          const state = await waitForNativeCapture(page,plan,capture)
          if (state.state !== 'ready') throw new Error('Native capture state changed before/during screenshot')
        } : undefined
        await captureSectionGroup(page, capture.sections, outputPath, verifyNative)
      } catch (error) {
        throw new Error(`Unable to capture ${capture.filename}: ${error?.message || error}`)
      }
      captured.push(capture.filename)
    }
  } finally {
    await browser.close()
  }
  process.stdout.write(JSON.stringify(plan ? {schema_version:plan.runner_result_schema_version,run_id:runId,
    backtest_id:backtestId,contract_schema_version:plan.contract_schema_version,captured,skipped} : {captured}))
}

main().catch((error) => {
  process.stderr.write(stripVTControlCharacters(String(error?.message || error)))
  process.exitCode = 1
})
