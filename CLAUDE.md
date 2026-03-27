# @eden_labs/branch — Servidor de Sinalização

## Escopo

Este repo contém **apenas o servidor de sinalização** da rede P2P do framework `@eden_labs/root`.
O cliente (reconexão, `addPeer`, `MultiP2PTransport`, etc.) vive no repo `@eden_labs/root`.

## O que este servidor faz (e o que não faz)

O servidor é a **única peça centralizada** de uma rede P2P mesh. Ele **não** gerencia sessões,
**não** controla a comunicação entre peers, e **não** lê conteúdo de mensagens.

Ele faz três coisas:

1. **Diretório de peers** — mantém um registro persistente de todos os peers que já se conectaram,
   incluindo `publicKey` e `lastSeen`. Quando um peer faz `join`, recebe uma amostra (até 50)
   dos peers conhecidos mais recentes. Peers antigos sem contato são removidos periodicamente.

2. **Sinalização P2P** — troca de endpoints UDP entre peers para viabilizar NAT hole punching.
   Um peer faz `register` com seu endpoint público (obtido via STUN), e outro peer faz
   `request_connect` para obter esse endpoint e `publicKey`, e iniciar o hole punching.

3. **Mensagens** — entrega de mensagens opacas (payload) entre peers online via WebSocket.
   O servidor nunca inspeciona o conteúdo — é um túnel cego. Mensagens para peers offline
   são descartadas silenciosamente.

## Modelo mental da rede

A rede é uma **teia crescente com limpeza periódica**:

- Peer A entra → fica registrado com `publicKey` e `lastSeen`
- Peer B entra → recebe amostra dos known (até 50, priorizando mais recentes)
- Servidor cai e volta → A e B reconectam, se reencontram via lista persistida
- Peers sem contato há muito tempo são removidos pela limpeza periódica (TTL configurável)
- Desconexão é **temporária** — o peer permanece em `known` até expirar

## Arquitetura do código

### `server.js`

Um único arquivo com duas exports:

- **`fileStorage`** — implementação de persistência em JSON file (`data/known-peers.json`).
  Interface: `{ load(): Promise<Map>, save(Map): Promise<void> }`.
  Formato no disco: `{ peers: { peerId: { publicKey, lastSeen } } }`.
  Backward-compatible: carrega formato antigo (`string[]`) sem quebrar.

- **`createSignalingServer({ storage, wss, cleanupTTL, cleanupInterval, maxPeers })`** — factory
  function que recebe dependências injetadas. Isso permite trocar o storage nos testes por um
  fake in-memory sem I/O.

### Configuração

| Parâmetro | Default | Descrição |
|-----------|---------|-----------|
| `storage` | `fileStorage` | Implementação de persistência |
| `wss` | — | Instância de WebSocketServer |
| `maxPeers` | `50` | Máximo de peers retornados no `joined` |
| `cleanupTTL` | — | Tempo (ms) sem contato antes de remover peer |
| `cleanupInterval` | — | Intervalo (ms) entre limpezas periódicas |

### Estado interno (dentro de `createSignalingServer`)

```
online: Map<peerId, { ws, endpoint }>          // em memória — peers conectados agora
known:  Map<peerId, { publicKey, lastSeen }>   // persistido — todos os peers que já fizeram join
```

- `online` é perdido no restart — isso é intencional. Peers reconectam.
- `known` é carregado do disco no boot e salvo a cada novo `join`.
- Peers em `known` são removidos pela limpeza periódica quando `lastSeen` excede o TTL.

### Fluxo de uma conexão WebSocket

Cada conexão WebSocket é um canal multiplexado. O mesmo socket serve para join, register,
request_connect e send. Não há handshake ou autenticação — o peerId e publicKey são declarados
pelo cliente no join.

**Validação de mensagens:**
- JSON malformado é descartado silenciosamente
- Mensagens sem `type` ou com tipo desconhecido são descartadas
- Cada tipo exige campos obrigatórios — mensagens incompletas são descartadas

Quando o WebSocket fecha:
1. O peer é removido de `online`
2. `peer_disconnected` é broadcastado para peers online (informativo)
3. O peer **permanece** em `known`

### Helpers internos

- `send(ws, msg)` — envia JSON se o socket está OPEN
- `broadcast(msg, excludePeerId)` — envia para todos os peers online, opcionalmente excluindo um
- `cleanup()` — remove peers com `lastSeen` expirado do `known` e salva

## Protocolo de Mensagens

### Descoberta de Peers

| Direção | Mensagem |
|---------|----------|
| cliente → servidor | `{ type: "join", peerId, publicKey }` |
| servidor → cliente | `{ type: "joined", peers: [{ peerId, publicKey }] }` — amostra dos known (até maxPeers), priorizando lastSeen recente |
| servidor → broadcast | `{ type: "peer_connected", peerId, publicKey }` — para peers online |
| servidor → broadcast | `{ type: "peer_disconnected", peerId }` — informativo |

### Sinalização P2P

| Direção | Mensagem |
|---------|----------|
| cliente → servidor | `{ type: "register", peerId, endpoint: { host, port } }` |
| servidor → cliente | `{ type: "registered" }` |
| cliente → servidor | `{ type: "request_connect", myId, targetId }` |
| servidor → cliente | `{ type: "peer_endpoint", peerId, endpoint: { host, port }, publicKey }` ou `{ type: "error", reason: "peer_not_found" }` |

### Mensagens entre Peers

| Direção | Mensagem |
|---------|----------|
| cliente → servidor | `{ type: "send", targetPeerId, payload }` |
| servidor → target | `{ type: "message", fromPeerId, payload }` — `fromPeerId` derivado do WS (quem mandou), não declarado na mensagem |

Send para target offline é descartado silenciosamente.

## Decisões

- **Test runner:** `node:test` (built-in, zero deps)
- **Testabilidade:** dependency injection via factory function — storage é injetável
- **Persistência:** JSON file simples — Map de peerIds com metadata
- **ESM:** `"type": "module"` no package.json
- **Mensagens offline:** descartadas silenciosamente (sem erro de volta)
- **Validação:** try/catch no JSON.parse, validação de tipo e campos obrigatórios

## Regras

- `register` pode ser chamado múltiplas vezes — atualiza endpoint, não duplica
- O mesmo WebSocket serve para todos os tipos de mensagem
- O servidor nunca fecha conexões WebSocket ativamente
- `known` cresce com joins e encolhe com limpeza periódica
- O servidor nunca lê conteúdo de payloads
- `fromPeerId` em mensagens é derivado do WS (join), nunca declarado pelo cliente
- `publicKey` é campo obrigatório no join

## Estrutura de Arquivos

```
server.js              # servidor (exports: createSignalingServer, fileStorage)
test/server.test.js    # testes unitários (40 testes, mocks in-memory)
data/known-peers.json  # persistência (criado em runtime, gitignored)
```
