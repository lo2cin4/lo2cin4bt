async ({url, run, candidate, id, perpetual, mode}) => {
  if (location.href !== url || document.readyState === 'loading') return null
  const failure = reason => ({state: 'error', reason})
  let root
  if (perpetual) {
    const roots = document.querySelectorAll('[data-capture-run-id][data-capture-candidate-id]')
    if (!roots.length) return null
    if (roots.length !== 1) return failure('capture_root_not_unique')
    root = roots[0]
    if (root.dataset.captureRunId !== run || root.dataset.captureCandidateId !== candidate) {
      return failure('capture_root_identity_mismatch')
    }
  }
  const sections = document.querySelectorAll(`[data-screenshot-section="${id}"]`)
  if (!sections.length) return null
  const section = sections[0]
  if (sections.length !== 1 || (root && !root.contains(section))) {
    return failure('capture_section_not_unique_or_outside_root')
  }
  if (perpetual) {
    const {captureState: state, captureReason: reason} = section.dataset
    if (state === 'loading') return null
    if (state === 'unavailable') {
      return reason?.trim() ? {state, reason} : failure('unavailable_without_reason')
    }
    if (state !== 'ready') return failure(reason || 'capture_invalid_or_error_state')
  }
  const bounds = section.getBoundingClientRect()
  if (!section.checkVisibility() || bounds.width <= 0 || bounds.height <= 0
    || section.querySelector('.chart-loading,.page-loading,.inline-loading')
    || !Array.from(section.querySelectorAll('.js-plotly-plot')).every(plot => Array.isArray(plot.data))) {
    return null
  }
  if (mode === 'measure') {
    return {state: 'ready', height: Math.ceil(Math.max(bounds.height, section.scrollHeight))}
  }
  await document.fonts.ready
  for (const animation of section.getAnimations({subtree: true})) {
    if (animation.effect?.getComputedTiming().endTime === Infinity) animation.cancel()
    else if (animation.playState === 'running') animation.finish()
  }
  section.scrollIntoView({block: 'center', inline: 'center', behavior: 'instant'})
  await new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve)))
  const box = section.getBoundingClientRect()
  if (!section.isConnected || !section.checkVisibility() || box.width <= 0 || box.height <= 0) return null
  const x = Math.floor(box.left + window.scrollX)
  const y = Math.floor(box.top + window.scrollY)
  return {state: 'ready', clip: {
    x, y, width: Math.ceil(box.right + window.scrollX) - x,
    height: Math.ceil(box.bottom + window.scrollY) - y, scale: 1,
  }}
}
