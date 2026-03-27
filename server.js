import { WebSocketServer } from 'ws'
import { readFile, writeFile, mkdir } from 'node:fs/promises'
import { dirname } from 'node:path'

const DATA_PATH = 'data/known-peers.json'

export const fileStorage = {
  async load() {
    try {
      const raw = await readFile(DATA_PATH, 'utf8')
      const parsed = JSON.parse(raw)
      // Migration: old format was string[], new format is { peers: { peerId: { publicKey } } }
      if (Array.isArray(parsed)) {
        const map = new Map()
        for (const id of parsed) map.set(id, { publicKey: null })
        return map
      }
      return new Map(Object.entries(parsed.peers || {}))
    } catch {
      return new Map()
    }
  },
  async save(peers) {
    await mkdir(dirname(DATA_PATH), { recursive: true })
    await writeFile(DATA_PATH, JSON.stringify({ peers: Object.fromEntries(peers) }))
  }
}

export async function createSignalingServer({ storage = fileStorage, wss, cleanupTTL, cleanupInterval, maxPeers = 50 } = {}) {
  const known = await storage.load()
  const online = new Map()

  function send(ws, msg) {
    if (ws.readyState === ws.OPEN) {
      ws.send(JSON.stringify(msg))
    }
  }

  function broadcast(msg, excludePeerId) {
    for (const [peerId, peer] of online) {
      if (peerId !== excludePeerId) {
        send(peer.ws, msg)
      }
    }
  }

  wss.on('connection', (ws) => {
    let peerIdForJoin = null

    ws.on('message', (raw) => {
      let msg
      try {
        msg = JSON.parse(raw)
      } catch {
        return
      }

      if (!msg.type) return

      const VALID_TYPES = ['join', 'register', 'request_connect', 'send']
      if (!VALID_TYPES.includes(msg.type)) return

      if (msg.type === 'join' && (!msg.peerId || !msg.publicKey)) return
      if (msg.type === 'register' && (!msg.peerId || !msg.endpoint)) return
      if (msg.type === 'request_connect' && (!msg.myId || !msg.targetId)) return
      if (msg.type === 'send' && (!msg.targetPeerId || !msg.payload)) return

      if (msg.type === 'join') {
        peerIdForJoin = msg.peerId
        known.set(msg.peerId, { publicKey: msg.publicKey, lastSeen: Date.now() })
        storage.save(known)
        online.set(msg.peerId, { ws, endpoint: null })
        const peers = [...known]
          .filter(([id]) => id !== msg.peerId)
          .sort((a, b) => (b[1].lastSeen || 0) - (a[1].lastSeen || 0))
          .slice(0, maxPeers)
          .map(([peerId, { publicKey }]) => ({ peerId, publicKey }))
        send(ws, { type: 'joined', peers })
        broadcast({ type: 'peer_connected', peerId: msg.peerId, publicKey: msg.publicKey }, msg.peerId)
      }

      if (msg.type === 'register') {
        const entry = online.get(msg.peerId)
        if (entry) {
          entry.endpoint = msg.endpoint
        } else {
          online.set(msg.peerId, { ws, endpoint: msg.endpoint })
        }
        send(ws, { type: 'registered' })
      }

      if (msg.type === 'request_connect') {
        const target = online.get(msg.targetId)
        const knownEntry = known.get(msg.targetId)
        if (target && target.endpoint && knownEntry) {
          send(ws, { type: 'peer_endpoint', peerId: msg.targetId, endpoint: target.endpoint, publicKey: knownEntry.publicKey })
        } else {
          send(ws, { type: 'error', reason: 'peer_not_found' })
        }
      }

      if (msg.type === 'send') {
        if (!peerIdForJoin) return
        const target = online.get(msg.targetPeerId)
        if (target) {
          send(target.ws, { type: 'message', fromPeerId: peerIdForJoin, payload: msg.payload })
        }
      }
    })

    ws.on('close', () => {
      if (peerIdForJoin) {
        online.delete(peerIdForJoin)
        broadcast({ type: 'peer_disconnected', peerId: peerIdForJoin })
      }
    })
  })

  function cleanup() {
    const now = Date.now()
    let changed = false
    for (const [peerId, entry] of known) {
      if (entry.lastSeen && (now - entry.lastSeen) > cleanupTTL) {
        known.delete(peerId)
        changed = true
      }
    }
    if (changed) storage.save(known)
  }

  let cleanupTimer = null
  if (cleanupTTL && cleanupInterval) {
    cleanupTimer = setInterval(cleanup, cleanupInterval)
    if (cleanupTimer.unref) cleanupTimer.unref()
  }

  return {
    getOnline: () => online,
    getKnown: () => known,
    cleanup,
    stopCleanup: () => { if (cleanupTimer) clearInterval(cleanupTimer) }
  }
}

// Run standalone
const isMain = !process.argv[1] || import.meta.url === `file://${process.argv[1]}`
if (isMain && process.argv[1]?.endsWith('server.js')) {
  const wss = new WebSocketServer({ port: 8080 })
  await createSignalingServer({ wss })
  console.log('Signaling server running on ws://localhost:8080')
}
