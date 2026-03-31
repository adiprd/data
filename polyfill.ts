import { WebSocket as WS } from "ws"
import { EventEmitter } from "events"

const emitter = new EventEmitter()

// ─────────────────────────────────────────────────────
// GLOBAL
// ─────────────────────────────────────────────────────
;(global as any).WebSocket = WS

// ─────────────────────────────────────────────────────
// INDEXED DB (SAFE STUB)
// ─────────────────────────────────────────────────────
;(global as any).indexedDB = {
  open: () => {
    const req: any = new EventEmitter()

    req.result = {
      objectStoreNames: {
        contains: () => false,
      },
      createObjectStore: () => {},
    }

    req.error = null
    req.onupgradeneeded = null
    req.onsuccess = null
    req.onerror = null

    setTimeout(() => {
      if (req.onupgradeneeded) req.onupgradeneeded({ target: req })
      if (req.onsuccess) req.onsuccess({ target: req })
    }, 0)

    return req
  },

  deleteDatabase: () => ({
    onsuccess: null,
    onerror: null,
  }),
}

// ─────────────────────────────────────────────────────
// IDBKeyRange
// ─────────────────────────────────────────────────────
;(global as any).IDBKeyRange = {
  bound: () => ({}),
  only: () => ({}),
  lowerBound: () => ({}),
  upperBound: () => ({}),
}

// ─────────────────────────────────────────────────────
// DOCUMENT (DOM MOCK)
// ─────────────────────────────────────────────────────
const documentMock: any = {
  addEventListener: (e: string, fn: any) => emitter.on(e, fn),
  removeEventListener: (e: string, fn: any) => emitter.off(e, fn),

  documentElement: {
    style: {},
  },

  createElement: (tag: string) => ({
    tagName: tag.toUpperCase(),
    style: {},
    children: [],
    setAttribute: () => {},
    appendChild: () => {},
    removeChild: () => {},
    getContext: () => ({}),
  }),

  createTextNode: (text: string) => ({ nodeValue: text }),

  body: {
    appendChild: () => {},
    removeChild: () => {},
  },
}

;(global as any).document = documentMock

// ─────────────────────────────────────────────────────
// WINDOW
// ─────────────────────────────────────────────────────
;(global as any).window = {
  addEventListener: (e: string, fn: any) => emitter.on(e, fn),
  removeEventListener: (e: string, fn: any) => emitter.off(e, fn),
  dispatchEvent: (e: any) => emitter.emit(e?.type ?? e, e),

  WebSocket: WS,
  indexedDB: (global as any).indexedDB,
  IDBKeyRange: (global as any).IDBKeyRange,

  document: documentMock,

  location: {
    href: "http://localhost",
  },

  navigator: {
    userAgent: "node",
    onLine: true,
  },

  getSelection: () => ({
    removeAllRanges: () => {},
  }),
}

// ─────────────────────────────────────────────────────
// NAVIGATOR (FIX FOR NODE 20+)
// ─────────────────────────────────────────────────────
Object.defineProperty(global, "navigator", {
  value: (global as any).window.navigator,
  configurable: true,
})

// ─────────────────────────────────────────────────────
// EXTRA SAFE GUARDS
// ─────────────────────────────────────────────────────
;(global as any).HTMLElement = function () {}
;(global as any).Node = function () {}

;(global as any).requestAnimationFrame = (cb: any) => setTimeout(cb, 0)
;(global as any).cancelAnimationFrame = (id: any) => clearTimeout(id)