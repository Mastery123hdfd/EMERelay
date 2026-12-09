const WebSocket = require('ws');

const port = Number(process.env.PORT || 8080);
const wss = new WebSocket.Server({ port });
const clients = new Set();
const matchByClient = new WeakMap();
let waitingClient = null;
let nextMatchId = 1;

function send(client, packet) {
  if (client && client.readyState === WebSocket.OPEN) {
    client.send(JSON.stringify(packet));
  }
}

function closeMatch(match, packetType, winner = '', closeReason = 'Match ended') {
  if (!match || match.ended) return;
  match.ended = true;

  const packet = { type: packetType, winner: winner || '' };
  for (const client of match.clients) send(client, packet);

  // Give both peers time to receive the final packet before closing their sockets.
  setTimeout(() => {
    for (const client of match.clients) {
      if (client.readyState === WebSocket.OPEN || client.readyState === WebSocket.CONNECTING)
        client.close(1000, closeReason);
    }
  }, 100);
}

function pairClients(ally, enemy) {
  const match = {
    id: nextMatchId++,
    clients: [ally, enemy],
    ended: false
  };
  matchByClient.set(ally, match);
  matchByClient.set(enemy, match);

  send(ally, { type: 'side assignment', side: 'ally' });
  send(enemy, { type: 'side assignment', side: 'enemy' });
  console.log(`Match ${match.id} paired: ally and enemy assigned`);
}

wss.on('connection', (ws) => {
  clients.add(ws);
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  if (waitingClient == null || waitingClient.readyState !== WebSocket.OPEN) {
    waitingClient = ws;
    console.log('Client connected and waiting for an opponent');
  } else {
    const ally = waitingClient;
    waitingClient = null;
    pairClients(ally, ws);
  }

  ws.on('message', (data) => {
    let packet;
    try {
      packet = JSON.parse(data.toString());
    } catch (error) {
      console.warn('Ignoring invalid JSON packet:', error.message);
      return;
    }

    const match = matchByClient.get(ws);
    if (!match || match.ended) {
      console.warn('Ignoring a packet from a client that is not in an active match');
      return;
    }

    const type = packet && String(packet.type || '').trim().toLowerCase();
    if (type === 'game end') {
      closeMatch(match, 'game end', packet.winner, 'Game ended');
      return;
    }
    if (type === 'disconnect' || type === 'leave match') {
      closeMatch(match, 'opponent disconnected', '', 'Opponent disconnected');
      return;
    }

    for (const client of match.clients) {
      if (client !== ws) send(client, packet);
    }
  });

  ws.on('close', () => {
    clients.delete(ws);
    if (waitingClient === ws) waitingClient = null;

    const match = matchByClient.get(ws);
    if (match && !match.ended)
      closeMatch(match, 'opponent disconnected', '', 'Opponent disconnected');

    console.log(`Client disconnected${match ? ` from match ${match.id}` : ''}`);
  });

  ws.on('error', (error) => console.error(error));
});

// Detect half-open connections so an abruptly lost peer is removed from its own match.
const heartbeat = setInterval(() => {
  for (const client of clients) {
    if (!client.isAlive) {
      client.terminate();
      continue;
    }
    client.isAlive = false;
    client.ping();
  }
}, 15000);

wss.on('close', () => clearInterval(heartbeat));
wss.on('listening', () => console.log(`Relay server listening on port ${port}`));
