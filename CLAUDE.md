# @eden_labs/branch — Servidor de Sinalização

## Escopo

Este repo contém **apenas o servidor de sinalização** da rede P2P do framework `@eden_labs/root`.
O cliente (reconexão, `addPeer`, `MultiP2PTransport`, etc.) vive no repo `@eden_labs/root`.

## O que este servidor faz (e o que não faz)

O servidor é a **única peça centralizada** de uma rede P2P mesh. Ele **não** gerencia sessões,
**não** controla a comunicação entre peers, e **não** lê conteúdo de mensagens.

Ele faz três coisas:

1. **Diretório de peers** — mantém um registro persistente de todos os peers que já se conectaram.
   Quando um peer faz `join`, recebe a lista completa de peers conhecidos (não só os online).
   O cliente então tenta se conectar a cada um — os offline simplesmente falham silenciosamente
   (o `MultiP2PTransport` já lida com isso via timeout).

2. **Sinalização P2P** — troca de endpoints UDP entre peers para viabilizar NAT hole punching.
   Um peer faz `register` com seu endpoint público (obtido via STUN), e outro peer faz
   `request_connect` para obter esse endpoint e iniciar o hole punching.

3. **Relay** — fallback quando hole punching falha. O servidor encaminha payloads opacos (base64)
   entre peers. O servidor nunca inspeciona o conteúdo — é um túnel cego.

## Modelo mental da rede

A rede é uma **teia crescente**. Não existe conceito de "sessão" ou "grupo temporário":

- Peer A entra → fica registrado **para sempre**
- Peer B entra → recebe lista com A, conecta-se a A
- Servidor cai e volta → A e B reconectam, se reencontram via lista persistida
- Peer C entra → recebe lista com A e B, conecta-se a ambos
- Desconexão é **sempre temporária** — o peer nunca é removido de `known`

Um peer só sairia da teia por remoção explícita (não implementado — fora do escopo atual).

## Arquitetura do código

### `server.js`

Um único arquivo com duas exports:

- **`fileStorage`** — implementação de persistência em JSON file (`data/known-peers.json`).
  Interface: `{ load(): Promise<Set>, save(Set): Promise<void> }`.

- **`createSignalingServer({ storage, wss })`** — factory function que recebe dependências
  injetadas. Isso permite trocar o storage nos testes por um fake in-memory sem I/O.

### Estado interno (dentro de `createSignalingServer`)

```
online: Map<peerId, { ws, endpoint }>    // em memória — peers conectados agora
known:  Set<peerId>                      // persistido — todos os peers que já fizeram join
relayMap: Map<peerId, ws>                // em memória — mapa de identify para relay
```

- `online` e `relayMap` são perdidos no restart — isso é intencional. Peers reconectam.
- `known` é carregado do disco no boot e salvo a cada novo `join`.
- `known` só cresce. Nunca remove entradas por desconexão.

### Fluxo de uma conexão WebSocket

Cada conexão WebSocket é um canal multiplexado. O mesmo socket serve para join, register,
request_connect, identify e relay. Não há handshake ou autenticação — o peerId é declarado
pelo cliente.

Quando o WebSocket fecha:
1. O peer é removido de `online` e `relayMap`
2. `peer_disconnected` é broadcastado para peers online (informativo)
3. O peer **permanece** em `known`

### Helpers internos

- `send(ws, msg)` — envia JSON se o socket está OPEN
- `broadcast(msg, excludePeerId)` — envia para todos os peers online, opcionalmente excluindo um

## Protocolo de Mensagens

### Descoberta de Peers

| Direção | Mensagem |
|---------|----------|
| cliente → servidor | `{ type: "join", peerId }` |
| servidor → cliente | `{ type: "joined", peers: string[] }` — todos os known, exceto o próprio |
| servidor → broadcast | `{ type: "peer_connected", peerId }` — para peers online |
| servidor → broadcast | `{ type: "peer_disconnected", peerId }` — informativo, não remove da teia |

### Sinalização P2P

| Direção | Mensagem |
|---------|----------|
| cliente → servidor | `{ type: "register", peerId, endpoint: { host, port } }` |
| servidor → cliente | `{ type: "registered" }` |
| cliente → servidor | `{ type: "request_connect", myId, targetId }` |
| servidor → cliente | `{ type: "peer_endpoint", endpoint: { host, port } }` ou `{ type: "error", reason }` |

### Relay

| Direção | Mensagem |
|---------|----------|
| cliente → servidor | `{ type: "identify", peerId }` |
| cliente → servidor | `{ type: "relay", fromPeerId, targetPeerId, payload }` |
| servidor → target | `{ type: "data", payload }` — encaminhado opaco |

Relay para target offline é descartado silenciosamente.

## Decisões

- **Test runner:** `node:test` (built-in, zero deps)
- **Testabilidade:** dependency injection via factory function — storage é injetável
- **Persistência:** JSON file simples — suficiente para um Set de peerIds
- **ESM:** `"type": "module"` no package.json
- **Relay offline:** descartado silenciosamente (sem erro de volta)

## Regras

- `register` pode ser chamado múltiplas vezes — atualiza endpoint, não duplica
- O mesmo WebSocket serve para todos os tipos de mensagem
- O servidor nunca fecha conexões WebSocket ativamente
- `known` só cresce — nunca remove entradas por desconexão
- O servidor nunca lê conteúdo de payloads de relay

## Estrutura de Arquivos

```
server.js              # servidor (exports: createSignalingServer, fileStorage)
test/server.test.js    # testes unitários (11 testes, mocks in-memory)
data/known-peers.json  # persistência (criado em runtime, gitignored)
```
