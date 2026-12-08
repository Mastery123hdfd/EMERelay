const WebSocket = require('ws');

const port = Number(process.env.PORT || 8080);
const wss = new WebSocket.Server({ port });
const clients = new Set();
let matchClosed = false;

function send(client, packet) {
  if (client.readyState === WebSocket.OPEN) client.send(JSON.stringify(packet));
}

function closeMatch(winner, packetType = 'game end') {
  if (matchClosed) return;
  matchClosed = true;
  const packet = JSON.stringify({ type: packetType, winner: winner || '' });
  for (const client of clients) {
    if (client.readyState === WebSocket.OPEN) client.send(packet);
  }
  // Let the end packet flush before closing both connections.
  setTimeout(() => {
    for (const client of clients) {
      if (client.readyState === WebSocket.OPEN || client.readyState === WebSocket.CONNECTING)
        client.close(1000, 'Game ended');
    }
  }, 100);
}

wss.on('connection', (ws) => {
  if (clients.size >= 2 || matchClosed) {
    ws.close(1000, 'Match unavailable');
    return;
  }

  clients.add(ws);
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  console.log(`Client ${clients.size - 1} connected`);

  if (clients.size === 2) {
    const [ally, enemy] = clients;
    send(ally, { type: 'side assignment', side: 'ally' });
    send(enemy, { type: 'side assignment', side: 'enemy' });
    console.log('Two clients negotiated; side assignments sent');
  }

  ws.on('message', (data) => {
    let packet;
    try {
      packet = JSON.parse(data.toString());
    } catch (error) {
      console.warn('Ignoring invalid JSON packet:', error.message);
      return;
    }

    if (packet && String(packet.type).toLowerCase() === 'game end') {
      closeMatch(packet.winner, 'game end');
      return;
    }

    for (const client of clients) {
      if (client !== ws) send(client, packet);
    }
  });

  ws.on('close', () => {
    clients.delete(ws);
    console.log('Client disconnected');
    if (!matchClosed && clients.size > 0)
      closeMatch('', 'opponent disconnected');
    if (clients.size === 0) matchClosed = false;
  });

  ws.on('error', (error) => console.error(error));
});

// Detect dead TCP connections that never complete a WebSocket close handshake.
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
