export function createWakeups() {
  const waiting = new Map<string, Set<() => void>>()
  const shutdown = new AbortController()

  function notify(path: string) {
    const callbacks = waiting.get(path)
    if (!callbacks) return
    for (const callback of callbacks) callback()
  }

  function wait(path: string, delay: number, signal: AbortSignal) {
    signal.throwIfAborted()
    shutdown.signal.throwIfAborted()
    const group = waiting.get(path) ?? new Set<() => void>()
    waiting.set(path, group)
    return new Promise<void>((resolve) => {
      const timer = setTimeout(finish, delay)
      function finish() {
        clearTimeout(timer)
        signal.removeEventListener('abort', finish)
        group.delete(finish)
        if (!group.size) waiting.delete(path)
        resolve()
      }
      group.add(finish)
      signal.addEventListener('abort', finish, { once: true })
    })
  }

  function dispose() {
    shutdown.abort()
    for (const path of waiting.keys()) notify(path)
  }

  return { notify, wait, dispose, signal: shutdown.signal }
}
