const express = require('express');
const { WebSocketServer } = require('ws');
const http = require('http');
const cors = require('cors');

const port = process.env.PORT || 8080;

const app = express();
app.use(cors());

// Healthcheck for Render
app.get('/ping', (req, res) => {
  res.status(200).send('OK');
});

const server = http.createServer(app);

const wss = new WebSocketServer({ server });

const clients = new Set();
let clientCounter = 0;

function broadcastActivePlayers() {
  const active = [];
  for (const c of clients) {
    if (c.playerId) active.push(c.playerId);
  }
  const msg = JSON.stringify({ type: 'presence', activePlayers: active });
  for (const c of clients) {
    if (c.readyState === c.OPEN) {
      c.send(msg);
    }
  }
  console.log(`[Backend] Broadcasted presence: ${active.length} active players`);
}

wss.on('connection', (ws) => {
  const clientId = ++clientCounter;
  console.log(`\n[Backend] [+] Client #${clientId} connected. Total active clients: ${clients.size + 1}`);
  clients.add(ws);

  ws.on('message', (message, isBinary) => {
    try {
      const text = message.toString();
      const parsed = JSON.parse(text);
      
      if (!Array.isArray(parsed)) {
        if (parsed.type === 'log') {
          console.log(`[Client #${clientId}] ${parsed.msg}`);
          return;
        }

        if (parsed.type === 'identify') {
          ws.playerId = parsed.playerId;
          console.log(`[Backend] Client #${clientId} identified as player: ${ws.playerId}`);
          broadcastActivePlayers();
          return;
        }

        if (parsed.type === 'hard_reset') {
          console.log(`[Backend] Client #${clientId} initiated HARD RESET. Broadcasting to all clients...`);
          const msg = JSON.stringify({ type: 'hard_reset' });
          for (const c of clients) {
            if (c.readyState === c.OPEN) c.send(msg);
          }
          return;
        }

        if (parsed.type === 'request_sync') {
          console.log(`[Backend] Client #${clientId} broadcasted a 'request_sync'. Forwarding to ${clients.size - 1} peers...`);
        } else {
          console.log(`[Backend] Client #${clientId} broadcasted an unknown object. Forwarding...`);
        }
      } else {
        console.log(`[Backend] Client #${clientId} broadcasted ${parsed.length} database changes. Forwarding to ${clients.size - 1} peers...`);
      }

    } catch (e) {
      console.log(`[Backend] Client #${clientId} broadcasted raw binary data. Forwarding...`);
    }

    // Broadcast to all OTHER connected clients
    for (const client of clients) {
      if (client !== ws && client.readyState === ws.OPEN) {
        client.send(message, { binary: isBinary });
      }
    }
  });

  ws.on('close', () => {
    clients.delete(ws);
    console.log(`\n[Backend] [-] Client #${clientId} disconnected. Total active clients: ${clients.size}`);
    broadcastActivePlayers();
  });

  ws.on('error', (err) => {
    console.error(`[Backend] [!] Client #${clientId} WebSocket error:`, err);
    clients.delete(ws);
    broadcastActivePlayers();
  });
});

server.listen(port, () => {
  console.log(`[Backend] Relay server listening on port ${port}`);
});
