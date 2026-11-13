/** One batch stream with a single bounded retry timer. */
export function subscribeBatchSocket(options: {
  create: () => WebSocket
  refresh: () => void
  shouldReconnect: () => boolean
  schedule?: (callback: () => void) => number
  cancel?: (id: number) => void
}): { dispose: () => void } {
  const schedule = options.schedule ?? ((callback) => window.setTimeout(callback, 1000))
  const cancel = options.cancel ?? ((id) => window.clearTimeout(id))
  let current: WebSocket | null = null
  let timer: number | null = null
  let disposed = false
  const connect = () => {
    if (disposed || !options.shouldReconnect()) return
    const socket = options.create()
    current = socket
    socket.onopen = () => { if (!disposed && current === socket) options.refresh() }
    socket.onmessage = () => { if (!disposed && current === socket) options.refresh() }
    socket.onclose = () => {
      if (disposed || current !== socket) return
      current = null
      if (timer === null && options.shouldReconnect()) {
        timer = schedule(() => { timer = null; connect() })
      }
    }
  }
  connect()
  return { dispose: () => {
    disposed = true
    if (timer !== null) { cancel(timer); timer = null }
    const socket = current
    current = null
    socket?.close()
  } }
}
