const bridge = window.bridge
const decoder = new TextDecoder('utf-8')

const WORKER = '/workers/main.js'

let workerBuffer = ''

const $ = (id) => document.getElementById(id)

function addLog(message, isError = false) {
 const logs = $('logs')
 const line = document.createElement('div')

 line.className = isError ? 'log-line error' : 'log-line'
 line.textContent = '[' + new Date().toLocaleTimeString() + '] ' + message

 logs.appendChild(line)
 logs.scrollTop = logs.scrollHeight
}

function sendCommand(type, payload = {}) {
 const command = {
  type,
  ...payload
 }

 bridge.writeWorkerIPC(WORKER, JSON.stringify(command) + '\n')
}

function renderState(state) {
 $('peer-id').textContent = state.peerId || '...'
 $('peers').textContent = String(state.peers || 0)
 $('highest-bid').textContent = String(state.highestBid || 0)

 if (state.roomCode) {
  $('room-code').textContent = state.roomCode
  $('room-code-input').value = state.roomCode
 } else {
  $('room-code').textContent = 'Sin sala'
 }

 renderAuction(state.auction)
 renderBids(state.bids || [])
}

function renderAuction(auction) {
 const container = $('auction-view')

 if (!auction) {
  container.innerHTML = '<p class="muted">Todavía no hay subasta activa.</p>'
  return
 }

 container.innerHTML = `
  <h3 class="auction-title">${escapeHtml(auction.title)}</h3>
  <p>${escapeHtml(auction.description || '')}</p>
  <p><strong>Precio inicial:</strong> ${auction.startingPrice}</p>
  <p><strong>Incremento mínimo:</strong> ${auction.minIncrement}</p>
  <p><strong>Owner:</strong> ${auction.owner}</p>
  <p><strong>Estado:</strong> ${auction.status}</p>
 `
}

function renderBids(bids) {
 const list = $('bids-list')

 if (!bids.length) {
  list.innerHTML = '<li class="muted">Sin pujas todavía.</li>'
  return
 }

 list.innerHTML = bids.map((bid) => {
  return `
   <li>
    <strong>${bid.amount}</strong>
    <br />
    <span class="muted">Peer: ${bid.bidder}</span>
   </li>
  `
 }).join('')
}

function escapeHtml(value) {
 return String(value)
  .replaceAll('&', '&amp;')
  .replaceAll('<', '&lt;')
  .replaceAll('>', '&gt;')
  .replaceAll('"', '&quot;')
  .replaceAll("'", '&#039;')
}

function handleWorkerMessage(message) {
 if (message.type === 'READY') {
  $('peer-id').textContent = message.peerId
  addLog('Worker listo. Peer local: ' + message.peerId)
  return
 }

 if (message.type === 'ROOM_READY') {
  $('room-code').textContent = message.roomCode
  $('room-code-input').value = message.roomCode
  addLog('Sala lista: ' + message.roomCode)
  return
 }

 if (message.type === 'PEERS') {
  $('peers').textContent = String(message.peers)
  return
 }

 if (message.type === 'STATE') {
  renderState(message)
  return
 }

 if (message.type === 'EVENT_APPLIED') {
  addLog('Evento aplicado: ' + message.event.type)
  return
 }

 if (message.type === 'LOG') {
  addLog(message.message)
  return
 }

 if (message.type === 'ERROR') {
  addLog(message.message, true)
  return
 }
}

bridge.startWorker(WORKER)

bridge.onWorkerIPC(WORKER, (data) => {
 workerBuffer += decoder.decode(data, { stream: true })

 let newlineIndex

 while ((newlineIndex = workerBuffer.indexOf('\n')) !== -1) {
  const line = workerBuffer.slice(0, newlineIndex)
  workerBuffer = workerBuffer.slice(newlineIndex + 1)

  if (!line.trim()) continue

  try {
   const message = JSON.parse(line)
   handleWorkerMessage(message)
  } catch (err) {
   addLog('Mensaje inválido desde worker', true)
  }
 }
})

bridge.onWorkerStdout(WORKER, (data) => {
 console.log('worker stdout:', decoder.decode(data))
})

bridge.onWorkerStderr(WORKER, (data) => {
 console.error('worker stderr:', decoder.decode(data))
})

bridge.onWorkerExit(WORKER, (code) => {
 addLog('Worker cerrado con código ' + code, true)
})

$('create-room').onclick = () => {
 sendCommand('CREATE_ROOM')
}

$('join-room').onclick = () => {
 sendCommand('JOIN_ROOM', {
  code: $('room-code-input').value
 })
}

$('create-auction').onclick = () => {
 sendCommand('CREATE_AUCTION', {
  title: $('auction-title').value,
  description: $('auction-description').value,
  startingPrice: $('starting-price').value,
  minIncrement: $('min-increment').value
 })
}

$('place-bid').onclick = () => {
 sendCommand('PLACE_BID', {
  amount: $('bid-amount').value
 })
}

$('close-auction').onclick = () => {
 sendCommand('CLOSE_AUCTION')
}