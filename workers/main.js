const Hyperswarm = require('hyperswarm')
const b4a = require('b4a')
const crypto = require('hypercore-crypto')

let swarm = null
let roomCode = null
let peerId = b4a.toString(crypto.randomBytes(4), 'hex')

let connections = new Set()
let seenEvents = new Set()

let auction = null
let bids = []

let ipcBuffer = ''

function sendToRenderer(type, payload = {}) {
 const message = JSON.stringify({
  type,
  ...payload
 })

 Bare.IPC.write(b4a.from(message + '\n'))
}

function log(message) {
 sendToRenderer('LOG', { message })
}

function sendError(message) {
 sendToRenderer('ERROR', { message })
}

function getHighestBidAmount() {
 if (bids.length === 0) {
  return auction ? Number(auction.startingPrice) : 0
 }

 return Math.max(...bids.map((bid) => Number(bid.amount)))
}

function getState() {
 return {
  peerId,
  roomCode,
  peers: connections.size,
  auction,
  bids,
  highestBid: getHighestBidAmount()
 }
}

function sendState() {
 sendToRenderer('STATE', getState())
}

function sendPeerCount() {
 sendToRenderer('PEERS', {
  peers: connections.size
 })
}

function encodeNetworkMessage(message) {
 return b4a.from(JSON.stringify(message) + '\n')
}

function sendToConnection(conn, message) {
 try {
  conn.write(encodeNetworkMessage(message))
 } catch (err) {
  log('No se pudo enviar mensaje a un peer: ' + err.message)
 }
}

function broadcast(message) {
 for (const conn of connections) {
  sendToConnection(conn, message)
 }
}

async function resetSwarm() {
 for (const conn of connections) {
  try {
   conn.destroy()
  } catch {}
 }

 connections.clear()
 sendPeerCount()

 if (swarm) {
  try {
   await swarm.destroy()
  } catch {}
 }

 swarm = null
}

async function startRoom(code) {
 await resetSwarm()

 roomCode = code
 const topic = b4a.from(code, 'hex')

 swarm = new Hyperswarm()

 swarm.on('connection', (conn, details) => {
  connections.add(conn)

  const remotePublicKey = details && details.publicKey
   ? b4a.toString(details.publicKey, 'hex').slice(0, 12)
   : 'unknown'

  log('Peer conectado: ' + remotePublicKey)
  sendPeerCount()
  sendState()

  sendToConnection(conn, {
   kind: 'HELLO',
   peerId,
   state: getState()
  })

  let buffer = ''

  conn.on('data', (chunk) => {
   buffer += b4a.toString(chunk)

   let newlineIndex

   while ((newlineIndex = buffer.indexOf('\n')) !== -1) {
    const line = buffer.slice(0, newlineIndex)
    buffer = buffer.slice(newlineIndex + 1)

    if (!line.trim()) continue

    try {
     const message = JSON.parse(line)
     handleNetworkMessage(message)
    } catch (err) {
     log('Mensaje P2P inválido recibido')
    }
   }
  })

  conn.on('close', () => {
   connections.delete(conn)
   log('Peer desconectado')
   sendPeerCount()
   sendState()
  })

  conn.on('error', (err) => {
   connections.delete(conn)
   log('Error con peer: ' + err.message)
   sendPeerCount()
   sendState()
  })
 })

 const discovery = swarm.join(topic, {
  client: true,
  server: true
 })

 if (discovery && discovery.flushed) {
  discovery.flushed().then(() => {
   log('Sala anunciada en Hyperswarm')
  }).catch(() => {
   log('No se pudo confirmar el anuncio de la sala')
  })
 }

 log('Unido a sala P2P: ' + code)
 sendToRenderer('ROOM_READY', {
  roomCode: code,
  peerId
 })

 sendState()
}

function createRoom() {
 const code = b4a.toString(crypto.randomBytes(32), 'hex')

 startRoom(code).catch((err) => {
  sendError('No se pudo crear la sala: ' + err.message)
 })
}

function joinRoom(code) {
 const normalizedCode = String(code || '').trim().toLowerCase()

 if (!/^[0-9a-f]{64}$/.test(normalizedCode)) {
  sendError('El código de sala debe tener 64 caracteres hexadecimales')
  return
 }

 startRoom(normalizedCode).catch((err) => {
  sendError('No se pudo unir a la sala: ' + err.message)
 })
}

function createEvent(type, data) {
 return {
  id: peerId + '-' + Date.now() + '-' + Math.random().toString(16).slice(2),
  type,
  from: peerId,
  data,
  createdAt: Date.now()
 }
}

function publishEvent(type, data) {
 const event = createEvent(type, data)

 applyEvent(event, true)

 broadcast({
  kind: 'EVENT',
  event
 })
}

function applyEvent(event, isLocal = false) {
 if (!event || !event.id || seenEvents.has(event.id)) {
  return
 }

 seenEvents.add(event.id)

 if (event.type === 'AUCTION_CREATED') {
  auction = {
   id: event.id,
   title: String(event.data.title || 'Subasta sin título'),
   description: String(event.data.description || ''),
   startingPrice: Number(event.data.startingPrice || 0),
   minIncrement: Number(event.data.minIncrement || 1),
   owner: event.from,
   status: 'open',
   createdAt: event.createdAt
  }

  bids = []

  log('Subasta creada por peer ' + event.from)
 }

 if (event.type === 'BID_PLACED') {
  if (!auction) {
   log('Puja ignorada: todavía no existe subasta')
   return
  }

  if (auction.status !== 'open') {
   log('Puja ignorada: la subasta está cerrada')
   return
  }

  const amount = Number(event.data.amount)

  if (!Number.isFinite(amount)) {
   log('Puja ignorada: cantidad inválida')
   return
  }

  const currentHighest = getHighestBidAmount()
  const minimumValidBid = bids.length === 0
   ? Number(auction.startingPrice)
   : currentHighest + Number(auction.minIncrement)

  if (amount < minimumValidBid) {
   if (isLocal) {
    sendError('La puja mínima válida es ' + minimumValidBid)
   }

   log('Puja ignorada: ' + amount + ' es menor que ' + minimumValidBid)
   return
  }

  bids.push({
   id: event.id,
   amount,
   bidder: event.from,
   createdAt: event.createdAt
  })

  bids.sort((a, b) => b.amount - a.amount)

  log('Nueva puja: ' + amount + ' por peer ' + event.from)
 }

 if (event.type === 'AUCTION_CLOSED') {
  if (!auction) {
   log('No se puede cerrar: no hay subasta')
   return
  }

  if (event.from !== auction.owner) {
   log('Cierre ignorado: solo el owner puede cerrar la subasta')
   return
  }

  auction.status = 'closed'
  auction.closedAt = event.createdAt

  log('Subasta cerrada por el owner')
 }

 sendToRenderer('EVENT_APPLIED', {
  event
 })

 sendState()
}

function mergeRemoteState(remoteState) {
 if (!remoteState) return

 if (remoteState.auction && !auction) {
  auction = remoteState.auction
  bids = Array.isArray(remoteState.bids) ? remoteState.bids : []
  log('Estado sincronizado desde otro peer')
  sendState()
  return
 }

 if (
  remoteState.auction &&
  auction &&
  Array.isArray(remoteState.bids) &&
  remoteState.bids.length > bids.length
 ) {
  bids = remoteState.bids
  log('Historial de pujas actualizado desde otro peer')
  sendState()
 }
}

function handleNetworkMessage(message) {
 if (message.kind === 'HELLO') {
  log('HELLO recibido de peer ' + message.peerId)
  mergeRemoteState(message.state)
  return
 }

 if (message.kind === 'EVENT') {
  applyEvent(message.event, false)
  return
 }
}

function createAuction(data) {
 if (!roomCode) {
  sendError('Primero tienes que crear o unirte a una sala')
  return
 }

 const title = String(data.title || '').trim()
 const description = String(data.description || '').trim()
 const startingPrice = Number(data.startingPrice)
 const minIncrement = Number(data.minIncrement)

 if (!title) {
  sendError('La subasta necesita un título')
  return
 }

 if (!Number.isFinite(startingPrice) || startingPrice < 0) {
  sendError('El precio inicial no es válido')
  return
 }

 if (!Number.isFinite(minIncrement) || minIncrement <= 0) {
  sendError('El incremento mínimo no es válido')
  return
 }

 publishEvent('AUCTION_CREATED', {
  title,
  description,
  startingPrice,
  minIncrement
 })
}

function placeBid(data) {
 if (!roomCode) {
  sendError('Primero tienes que crear o unirte a una sala')
  return
 }

 if (!auction) {
  sendError('Todavía no hay ninguna subasta activa')
  return
 }

 const amount = Number(data.amount)

 if (!Number.isFinite(amount)) {
  sendError('La puja no es válida')
  return
 }

 publishEvent('BID_PLACED', {
  amount
 })
}

function closeAuction() {
 if (!auction) {
  sendError('No hay subasta para cerrar')
  return
 }

 publishEvent('AUCTION_CLOSED', {})
}

function handleCommand(command) {
 if (!command || !command.type) return

 if (command.type === 'CREATE_ROOM') {
  createRoom()
  return
 }

 if (command.type === 'JOIN_ROOM') {
  joinRoom(command.code)
  return
 }

 if (command.type === 'CREATE_AUCTION') {
  createAuction(command)
  return
 }

 if (command.type === 'PLACE_BID') {
  placeBid(command)
  return
 }

 if (command.type === 'CLOSE_AUCTION') {
  closeAuction()
  return
 }
}

Bare.IPC.on('data', (chunk) => {
 ipcBuffer += b4a.toString(chunk)

 let newlineIndex

 while ((newlineIndex = ipcBuffer.indexOf('\n')) !== -1) {
  const line = ipcBuffer.slice(0, newlineIndex)
  ipcBuffer = ipcBuffer.slice(newlineIndex + 1)

  if (!line.trim()) continue

  try {
   const command = JSON.parse(line)
   handleCommand(command)
  } catch (err) {
   sendError('Comando inválido desde la UI')
  }
 }
})

sendToRenderer('READY', {
 peerId
})

log('Worker P2P iniciado con peerId ' + peerId)