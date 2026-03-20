import { WebSocketServer } from 'ws'
import { readFile, writeFile, mkdir } from 'node:fs/promises'
import { dirname } from 'node:path'

const DATA_PATH = 'data/known-peers.json'

export const fileStorage = {
  async load() {
    try {
      const raw = await readFile(DATA_PATH, 'utf8')
      return new Set(JSON.parse(raw))
    } catch {
      return new Set()
    }
  },
  async save(peers) {
    await mkdir(dirname(DATA_PATH), { recursive: true })
    await writeFile(DATA_PATH, JSON.stringify([...peers]))
  }
}

export async function createSignalingServer({ storage = fileStorage, wss } = {}) {
  const known = await storage.load()
  const online = new Map()
  const relayMap = new Map()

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
      const msg = JSON.parse(raw)

      if (msg.type === 'join') {
        peerIdForJoin = msg.peerId
        known.add(msg.peerId)
        storage.save(known)
        online.set(msg.peerId, { ws, endpoint: null })
        const peers = [...known].filter(id => id !== msg.peerId)
        send(ws, { type: 'joined', peers })
        broadcast({ type: 'peer_connected', peerId: msg.peerId }, msg.peerId)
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
        if (target && target.endpoint) {
          send(ws, { type: 'peer_endpoint', endpoint: target.endpoint })
        } else {
          send(ws, { type: 'error', reason: 'peer not online' })
        }
      }

      if (msg.type === 'identify') {
        relayMap.set(msg.peerId, ws)
      }

      if (msg.type === 'relay') {
        const targetWs = relayMap.get(msg.targetPeerId)
        if (targetWs && targetWs.readyState === targetWs.OPEN) {
          send(targetWs, { type: 'data', payload: msg.payload })
        }
      }
    })

    ws.on('close', () => {
      if (peerIdForJoin) {
        online.delete(peerIdForJoin)
        relayMap.delete(peerIdForJoin)
        broadcast({ type: 'peer_disconnected', peerId: peerIdForJoin })
      }
    })
  })

  return {
    getOnline: () => online,
    getKnown: () => known
  }
}

// Run standalone
const isMain = !process.argv[1] || import.meta.url === `file://${process.argv[1]}`
if (isMain && process.argv[1]?.endsWith('server.js')) {
  const wss = new WebSocketServer({ port: 8080 })
  await createSignalingServer({ wss })
  console.log('Signaling server running on ws://localhost:8080')
}
