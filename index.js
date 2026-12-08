const WebSocket = require("ws");

const wss = new WebSocket.Server({ port: 8080 });

let clients = [];
let negotiated = false;
let shuttingDown = false;

function sendJson(ws, packet, callback) {
    if (ws.readyState !== WebSocket.OPEN) {
        if (callback) callback(new Error("Client is not connected"));
        return;
    }

    ws.send(JSON.stringify(packet), callback);
}

function finishMatch(packet, closeCode = 1000, closeReason = "Game finished") {
    if (shuttingDown) return;
    shuttingDown = true;

    const matchClients = [...clients].filter(
        client => client.readyState === WebSocket.OPEN
    );

    if (matchClients.length === 0) {
        closeMatchClients(closeCode, closeReason);
        return;
    }

    let pending = matchClients.length;
    let finalized = false;

    const finalize = () => {
        if (finalized) return;
        finalized = true;
        closeMatchClients(closeCode, closeReason);
    };

    for (const client of matchClients) {
        sendJson(client, packet, () => {
            pending -= 1;
            if (pending === 0) finalize();
        });
    }

    // Ensure a stalled client cannot keep the match open.
    setTimeout(finalize, 500);
}

function closeMatchClients(closeCode, closeReason) {
    for (const client of clients) {
        if (
            client.readyState === WebSocket.OPEN ||
            client.readyState === WebSocket.CONNECTING
        ) {
            client.close(closeCode, closeReason);

            // Force-close clients that do not complete the close handshake.
            setTimeout(() => {
                if (client.readyState !== WebSocket.CLOSED) {
                    client.terminate();
                }
            }, 2000);
        }
    }
}

function resetMatchIfEmpty() {
    if (clients.length === 0) {
        negotiated = false;
        shuttingDown = false;
    }
}

wss.on("connection", ws => {
    if (clients.length >= 2 || shuttingDown) {
        ws.close(1013, "Server full");
        return;
    }

    clients.push(ws);
    const clientId = clients.length - 1;
    console.log(`Client ${clientId} connected`);

    if (clients.length === 2) {
        negotiated = true;
        console.log("Both clients connected; assigning sides");

        clients.forEach((client, index) => {
            sendJson(
                client,
                {
                    type: "side assignment",
                    side: index === 0 ? "ally" : "enemy"
                },
                error => {
                    if (error) {
                        console.error("Side assignment failed:", error.message);
                        finishMatch(
                            { type: "opponent disconnected" },
                            1001,
                            "Side assignment failed"
                        );
                    }
                }
            );
        });
    }

    ws.on("message", (data, isBinary) => {
        if (!negotiated || shuttingDown) return;

        let packet;
        try {
            packet = JSON.parse(data.toString());
        } catch {
            console.warn(`Ignoring invalid packet from client ${clientId}`);
            return;
        }

        const type = String(packet.type || "").trim().toLowerCase();

        if (type === "game end" || type === "disconnect") {
            console.log(`Client ${clientId} ended the game`);
            finishMatch({ type: "game end" }, 1000, "Game ended");
            return;
        }

        const other = clients.find(client => client !== ws);
        if (!other || other.readyState !== WebSocket.OPEN) return;

        // Preserve text packets as text so the Unity client can parse the JSON.
        other.send(isBinary ? data : data.toString(), { binary: isBinary });
    });

    ws.on("close", () => {
        console.log(`Client ${clientId} disconnected`);
        clients = clients.filter(client => client !== ws);

        if (negotiated && !shuttingDown && clients.length > 0) {
            finishMatch(
                { type: "opponent disconnected" },
                1001,
                "Opponent disconnected"
            );
        }

        resetMatchIfEmpty();
    });

    ws.on("error", error => {
        console.error(`Client ${clientId} error:`, error.message);
    });
});

console.log("Relay server listening on port 8080");