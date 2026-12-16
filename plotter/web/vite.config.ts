import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

// plotly.js/src/registry.js has a conditional `if (bpmName === 'map') require('maplibre-gl/dist/maplibre-gl.css')`.
// Rollup's CJS analyzer statically bundles that 65 kB MapLibre stylesheet even though
// lo2cin4bt registers zero map traces. Strip it unless a map trace is ever added.
function stripUnusedPlotlyMaplibreCss() {
  const virtualId = '\0plotly-unused-maplibre-css'
  return {
    name: 'strip-unused-plotly-maplibre-css',
    enforce: 'pre' as const,
    resolveId(id: string) {
      if (id === 'maplibre-gl/dist/maplibre-gl.css' || id.replace(/\\/g, '/').endsWith('maplibre-gl/dist/maplibre-gl.css')) {
        return virtualId
      }
      return null
    },
    load(id: string) {
      if (id === virtualId) return 'export default {}'
      return null
    },
  }
}

export default defineConfig({
  plugins: [react(), stripUnusedPlotlyMaplibreCss()],
  build: {
    outDir: 'dist',
    emptyOutDir: true,
    // The precise fail-closed limits live in scripts/performanceBudget.mjs.
    // Keep Vite's generic warning aligned so accepted local Plotly builds stay quiet.
    chunkSizeWarningLimit: 2_000,
  },
  server: {
    port: 5173,
    strictPort: true,
    proxy: {
      '^/api/(app|factor-research)/': {
        target: 'http://127.0.0.1:2424',
        changeOrigin: true,
      },
    },
  },
})
