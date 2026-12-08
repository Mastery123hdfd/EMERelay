const WebSocket = require('ws');

const wss = new WebSocket.Server({ port: 8080 });

let clients = [];

wss.on('connection', (ws) => {
    if (clients.length >= 2) {
        ws.close(1000, 'Server full');
        return;
    }

    clients.push(ws);

    const id = clients.length - 1;
    console.log(`Client ${id} connected`);

    ws.on('message', (data) => {
        // Find the other client
        const other = clients.find(client => client !== ws);

        if (other && other.readyState === WebSocket.OPEN) {
            other.send(data);
        }
    });

    ws.on('close', () => {
        console.log(`Client ${id} disconnected`);
        clients = clients.filter(client => client !== ws);
    });

    ws.on('error', (err) => {
        console.error(err);
    });
});

console.log('Relay server listening on port 8080');