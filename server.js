// server.js (HTTP + WebSocket, Node v22+, uuid@8)
const http = require('http');
const fs = require('fs');
const path = require('path');
const WebSocket = require('ws');
const { v4: uuidv4 } = require('uuid');

// --- Simple inline profanity filter ---
const badWords = ['badword1','badword2','etc']; // add more words
function clean(text) {
  let t = text;
  for (const w of badWords) {
    const regex = new RegExp(w, 'gi');
    t = t.replace(regex, '*'.repeat(w.length));
  }
  return t;
}

// --- HTTP server to serve client.html and React app ---
const server = http.createServer((req, res) => {
  // Serve original HTML client
  if (req.url === '/client.html') {
    const filePath = path.join(__dirname, 'client.html');
    fs.readFile(filePath, (err, data) => {
      if (err) {
        res.writeHead(500);
        res.end('Error loading file');
        return;
      }
      res.writeHead(200, {'Content-Type': 'text/html'});
      res.end(data);
    });
  }
  // Serve React app build files
  else if (req.url === '/' || req.url.startsWith('/static/') || req.url.endsWith('.js') || req.url.endsWith('.css') || req.url.endsWith('.json')) {
    const reactBuildPath = path.join(__dirname, 'chat-app-react', 'build');
    let filePath;
    
    if (req.url === '/') {
      filePath = path.join(reactBuildPath, 'index.html');
    } else {
      filePath = path.join(reactBuildPath, req.url);
    }
    
    fs.readFile(filePath, (err, data) => {
      if (err) {
        if (req.url === '/') {
          // Fallback to React development server message
          res.writeHead(200, {'Content-Type': 'text/html'});
          res.end(`
            <!DOCTYPE html>
            <html>
            <head><title>Random Chat - React App</title></head>
            <body style="font-family: Arial, sans-serif; padding: 20px; text-align: center;">
              <h1>Random Chat - React App</h1>
              <p>React app is not built yet. Please run:</p>
              <code style="background: #f5f5f5; padding: 10px; display: block; margin: 10px 0;">
                cd chat-app-react && npm run build
              </code>
              <p>Or use the original HTML version:</p>
              <a href="/client.html" style="color: #007bff;">Open Original Chat</a>
            </body>
            </html>
          `);
        } else {
          res.writeHead(404);
          res.end('File not found');
        }
        return;
      }
      
      const ext = path.extname(filePath);
      let contentType = 'text/html';
      if (ext === '.js') contentType = 'application/javascript';
      else if (ext === '.css') contentType = 'text/css';
      else if (ext === '.json') contentType = 'application/json';
      
      res.writeHead(200, {'Content-Type': contentType});
      res.end(data);
    });
  }
  else {
    res.writeHead(404);
    res.end('Not found');
  }
});

// --- WebSocket server ---
const wss = new WebSocket.Server({ server });

const waitingQueue = [];
const rooms = new Map();
const RATE_WINDOW_MS = 5000;
const MAX_MESSAGES_PER_WINDOW = 8;

function makeMeta(ws) {
  return {
    id: ws.id,
    createdAt: ws.createdAt,
    lastMessageTimestamps: ws.lastMessageTimestamps || []
  };
}

wss.on('connection', (ws, req) => {
  ws.id = uuidv4();
  ws.createdAt = Date.now();
  ws.lastMessageTimestamps = [];
  ws.isAlive = true;
  ws.ip = req.socket.remoteAddress || req.headers['x-forwarded-for'] || 'unknown';

  ws.sendJSON = (obj) => {
    if (ws.readyState === WebSocket.OPEN) {
      try {
        ws.send(JSON.stringify(obj));
      } catch (error) {
        console.error('Failed to send message to client:', error.message);
      }
    }
  };

  console.log(`New connection from ${ws.ip} (ID: ${ws.id})`);
  ws.sendJSON({ type: 'status', status: 'Connected - Ready to chat!' });
  // Broadcast current online count to all clients
  wss.clients.forEach((client) => {
    if (client.readyState === WebSocket.OPEN) {
      client.send(JSON.stringify({ type: 'user_count', count: wss.clients.size }));
    }
  });

  ws.on('pong', () => {
    ws.isAlive = true;
    console.log(`Pong received from ${ws.id}`);
  });

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch (e) { return; }

    // ---------- FIND / PAIR ----------
    if (msg.type === 'find') {
      if (waitingQueue.includes(ws)) {
        console.log(`Client ${ws.id} already in waiting queue`);
        return;
      }
      
      if (ws.roomId) {
        console.log(`Client ${ws.id} already in a room, ignoring find request`);
        ws.sendJSON({ type: 'error', message: 'You are already in a chat room' });
        return;
      }
      
      if (waitingQueue.length === 0) {
        waitingQueue.push(ws);
        ws.sendJSON({ type: 'waiting' });
        console.log(`Client ${ws.id} added to waiting queue (${waitingQueue.length} waiting)`);
        return;
      }
      
      const partner = waitingQueue.shift();
      if (!partner || partner.readyState !== WebSocket.OPEN) {
        waitingQueue.push(ws);
        ws.sendJSON({ type: 'waiting' });
        console.log(`Partner not available, client ${ws.id} added to waiting queue`);
        return;
      }
      
      const roomId = uuidv4();
      rooms.set(roomId, [partner, ws]);
      partner.roomId = roomId;
      ws.roomId = roomId;
      
      console.log(`Matched clients ${partner.id} and ${ws.id} in room ${roomId}`);
      partner.sendJSON({ type: 'matched', roomId, you: 'A' });
      ws.sendJSON({ type: 'matched', roomId, you: 'B' });
      return;
    }

    // ---------- CHAT RELAY ----------
    if (msg.type === 'chat') {
      if (!ws.roomId) {
        ws.sendJSON({ type: 'error', message: 'Not in a room' });
        return;
      }
      if (typeof msg.text !== 'string') return;

      const now = Date.now();
      ws.lastMessageTimestamps = (ws.lastMessageTimestamps || []).filter(ts => ts > now - RATE_WINDOW_MS);
      if (ws.lastMessageTimestamps.length >= MAX_MESSAGES_PER_WINDOW) {
        ws.sendJSON({ type: 'error', message: 'Rate limit exceeded. Slow down.' });
        return;
      }
      ws.lastMessageTimestamps.push(now);

      const text = msg.text.slice(0, 1000);
      const cleanText = clean(text);

      const pair = rooms.get(ws.roomId) || [];
      for (const peer of pair) {
        if (peer !== ws && peer.readyState === WebSocket.OPEN) {
          peer.sendJSON({ type: 'chat', text: cleanText });
        }
      }
      ws.sendJSON({ type: 'chat_sent', text: cleanText });
      return;
    }

    // ---------- NEXT ----------
    if (msg.type === 'next') {
      if (ws.roomId) {
        const pair = rooms.get(ws.roomId) || [];
        console.log(`Client ${ws.id} requesting next partner, leaving room ${ws.roomId}`);
        
        for (const peer of pair) {
          if (peer !== ws && peer.readyState === WebSocket.OPEN) {
            peer.sendJSON({ type: 'partner_left' });
            peer.roomId = null;
            console.log(`Notified partner ${peer.id} about next request`);
          }
        }
        rooms.delete(ws.roomId);
        ws.roomId = null;
      }
      
      // Automatically start looking for next partner
      setTimeout(() => {
        if (ws.readyState === WebSocket.OPEN && !ws.roomId) {
          ws.sendJSON({ type: 'status', status: 'Looking for next partner...' });
          // Trigger find logic
          const findMsg = { type: 'find' };
          ws.emit('message', JSON.stringify(findMsg));
        }
      }, 100);
      return;
    }

    // ---------- REPORT ----------
    if (msg.type === 'report') {
      const report = {
        reporter: makeMeta(ws),
        reason: msg.reason || 'no reason',
        timestamp: Date.now(),
        partnerId: null
      };
      if (ws.roomId) {
        const pair = rooms.get(ws.roomId) || [];
        const partner = pair.find(p => p !== ws);
        if (partner) report.partnerId = partner.id;
      }
      console.log('REPORT:', JSON.stringify(report));
      ws.sendJSON({ type: 'reported', status: 'ok' });
      return;
    }
  });

  ws.on('close', (code, reason) => {
    const qi = waitingQueue.indexOf(ws);
    if (qi !== -1) {
      waitingQueue.splice(qi, 1);
      console.log(`Client ${ws.id} removed from waiting queue`);
    }

    if (ws.roomId) {
      const pair = rooms.get(ws.roomId) || [];
      console.log(`Client ${ws.id} disconnected from room ${ws.roomId}`);
      
      for (const peer of pair) {
        if (peer !== ws && peer.readyState === WebSocket.OPEN) {
          peer.sendJSON({ type: 'partner_left' });
          peer.roomId = null;
          console.log(`Notified partner ${peer.id} about disconnection`);
        }
      }
      rooms.delete(ws.roomId);
    }
    
    const disconnectReason = reason ? reason.toString() : 'Unknown';
    console.log(`Client ${ws.id} disconnected (Code: ${code}, Reason: ${disconnectReason})`);
    // Update online count after a disconnect
    wss.clients.forEach((client) => {
      if (client.readyState === WebSocket.OPEN) {
        client.send(JSON.stringify({ type: 'user_count', count: wss.clients.size }));
      }
    });
  });

  ws.on('error', (error) => {
    console.error(`WebSocket error for client ${ws.id}:`, error.message);
    ws.sendJSON({ type: 'error', message: 'Connection error occurred' });
  });
});

// --- Heartbeat / keep-alive ---
setInterval(() => {
  wss.clients.forEach((ws) => {
    if (!ws.isAlive) {
      console.log(`Terminating unresponsive client ${ws.id}`);
      ws.terminate();
      return;
    }
    ws.isAlive = false;
    ws.ping(() => {});
  });
}, 30000);

// --- Server statistics logging ---
setInterval(() => {
  const stats = {
    totalConnections: wss.clients.size,
    waitingQueue: waitingQueue.length,
    activeRooms: rooms.size,
    timestamp: new Date().toISOString()
  };
  console.log('Server Stats:', JSON.stringify(stats));
}, 60000); // Log every minute

// --- Start HTTP + WebSocket server ---
server.listen(8080, () => {
  console.log('🚀 HTTP + WebSocket server running!');
  console.log('📍 React App (new UI): http://localhost:8080/');
  console.log('📍 Original HTML: http://localhost:8080/client.html');
  console.log('⚡ WebSocket endpoint: ws://localhost:8080');
});
