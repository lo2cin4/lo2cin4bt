import React from 'react'
import { createRoot } from 'react-dom/client'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { SelectedReplayButton } from '../src/components/SelectedReplayButton'

const client = new QueryClient({ defaultOptions: { queries: { retry: false }, mutations: { retry: false } } })
createRoot(document.getElementById('root')!).render(
  <QueryClientProvider client={client}>
    <SelectedReplayButton runId="run" candidateId="candidate" language="en" onComplete={() => {}} />
  </QueryClientProvider>,
)
