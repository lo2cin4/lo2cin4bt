import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

export default defineConfig({
  plugins: [react()],
  build: {
    outDir: 'dist',
    emptyOutDir: true,
    // The precise fail-closed limits live in scripts/performanceBudget.mjs.
    // Keep Vite's generic warning aligned so accepted local Plotly builds stay quiet.
    chunkSizeWarningLimit: 5_100,
  },
  server: {
    port: 5173,
    strictPort: true,
    proxy: {
      '/api/app': {
        target: 'http://127.0.0.1:2424',
        changeOrigin: true,
      },
    },
  },
})
