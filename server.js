require('dotenv').config();
const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const fs = require('fs');
const path = require('path');
const multer = require('multer');
const { Pool } = require('pg');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

const DATA_DIR = path.join(__dirname, 'data');
const PHOTO_DIR = path.join(DATA_DIR, 'photos');
const FAMILY_PASSWORD = process.env.FAMILY_PASSWORD || '12345';
const PORT = process.env.PORT || 3000;

if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });
if (!fs.existsSync(PHOTO_DIR)) fs.mkdirSync(PHOTO_DIR, { recursive: true });

const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
  ssl: process.env.DATABASE_URL && !process.env.DATABASE_URL.includes('localhost')
    ? { rejectUnauthorized: false }
    : false
});

async function initDb() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS users (
      id SERIAL PRIMARY KEY,
      name TEXT UNIQUE NOT NULL,
      created_at TIMESTAMPTZ DEFAULT NOW()
    );
    CREATE TABLE IF NOT EXISTS messages (
      id SERIAL PRIMARY KEY,
      author TEXT NOT NULL,
      text TEXT NOT NULL,
      time TIMESTAMPTZ DEFAULT NOW(),
      reactions JSONB DEFAULT '{}'::jsonb
    );
    CREATE TABLE IF NOT EXISTS notes (
      id SERIAL PRIMARY KEY,
      author TEXT NOT NULL,
      text TEXT NOT NULL,
      time TIMESTAMPTZ DEFAULT NOW()
    );
    CREATE TABLE IF NOT EXISTS calendar (
      id SERIAL PRIMARY KEY,
      author TEXT NOT NULL,
      title TEXT NOT NULL,
      date TEXT NOT NULL,
      time TIMESTAMPTZ DEFAULT NOW()
    );
    CREATE TABLE IF NOT EXISTS photos (
      id SERIAL PRIMARY KEY,
      url TEXT NOT NULL,
      author TEXT NOT NULL,
      time TIMESTAMPTZ DEFAULT NOW()
    );
  `);
}

const upload = multer({
  storage: multer.diskStorage({
    destination: PHOTO_DIR,
    filename: (req, file, cb) => cb(null, Date.now() + '-' + file.originalname.replace(/[^a-zA-Z0-9.]/g, '_'))
  }),
  limits: { fileSize: 10 * 1024 * 1024 }
});

app.use(express.static(path.join(__dirname, 'public')));
app.use('/photos', express.static(PHOTO_DIR));

app.post('/api/upload', upload.single('photo'), async (req, res) => {
  if (!req.file) return res.status(400).json({ error: 'no file' });
  const photo = { url: '/photos/' + req.file.filename, author: req.body.author || 'Гость' };
  try {
    const result = await pool.query(
      'INSERT INTO photos (url, author) VALUES ($1, $2) RETURNING *',
      [photo.url, photo.author]
    );
    const saved = result.rows[0];
    broadcast({ type: 'photo', photo: saved });
    res.json(saved);
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: 'db error' });
  }
});

const clients = new Map();

wss.on('connection', (ws) => {
  ws.on('message', async (raw) => {
    let data;
    try { data = JSON.parse(raw); } catch { return; }

    if (data.type === 'auth') {
      if (data.password !== FAMILY_PASSWORD) {
        return ws.send(JSON.stringify({ type: 'auth_error' }));
      }
      const name = (data.name || 'Гость').trim().slice(0, 30);
      try {
        await pool.query('INSERT INTO users (name) VALUES ($1) ON CONFLICT (name) DO NOTHING', [name]);
        clients.set(ws, { name });

        const [messages, photos, notes, calendar, users] = await Promise.all([
          pool.query('SELECT * FROM messages ORDER BY time DESC LIMIT 500'),
          pool.query('SELECT * FROM photos ORDER BY time DESC LIMIT 200'),
          pool.query('SELECT * FROM notes ORDER BY time DESC LIMIT 100'),
          pool.query('SELECT * FROM calendar ORDER BY date ASC'),
          pool.query('SELECT name FROM users ORDER BY name')
        ]);

        ws.send(JSON.stringify({
          type: 'auth_ok',
          messages: messages.rows.reverse(),
          photos: photos.rows,
          notes: notes.rows,
          calendar: calendar.rows,
          users: users.rows.map(r => r.name),
          online: [...clients.values()].map(c => c.name)
        }));
        broadcastOnline();
      } catch (e) {
        console.error(e);
        ws.send(JSON.stringify({ type: 'auth_error' }));
      }
      return;
    }

    if (!clients.has(ws)) return;
    const user = clients.get(ws).name;

    if (data.type === 'message') {
      const text = String(data.text).slice(0, 2000);
      try {
        const r = await pool.query(
          'INSERT INTO messages (author, text) VALUES ($1, $2) RETURNING *',
          [user, text]
        );
        broadcast({ type: 'message', message: r.rows[0] });
      } catch (e) { console.error(e); }
    }

    if (data.type === 'note') {
      const text = String(data.text).slice(0, 500);
      try {
        const r = await pool.query(
          'INSERT INTO notes (author, text) VALUES ($1, $2) RETURNING *',
          [user, text]
        );
        broadcast({ type: 'note', note: r.rows[0] });
      } catch (e) { console.error(e); }
    }

    if (data.type === 'calendar') {
      const title = String(data.title).slice(0, 100);
      const date = String(data.date).slice(0, 10);
      try {
        const r = await pool.query(
          'INSERT INTO calendar (author, title, date) VALUES ($1, $2, $3) RETURNING *',
          [user, title, date]
        );
        broadcast({ type: 'calendar', event: r.rows[0] });
      } catch (e) { console.error(e); }
    }

    if (data.type === 'reaction') {
      try {
        const r = await pool.query('SELECT reactions FROM messages WHERE id = $1', [data.msgId]);
        if (r.rows.length === 0) return;
        const reactions = r.rows[0].reactions || {};
        reactions[data.emoji] = (reactions[data.emoji] || 0) + 1;
        await pool.query('UPDATE messages SET reactions = $1 WHERE id = $2', [JSON.stringify(reactions), data.msgId]);
        broadcast({ type: 'reaction', msgId: data.msgId, emoji: data.emoji, count: reactions[data.emoji] });
      } catch (e) { console.error(e); }
    }
  });

  ws.on('close', () => { clients.delete(ws); broadcastOnline(); });
});

function broadcast(obj) {
  const str = JSON.stringify(obj);
  for (const ws of clients.keys()) {
    if (ws.readyState === WebSocket.OPEN) ws.send(str);
  }
}

function broadcastOnline() {
  broadcast({ type: 'online', users: [...clients.values()].map(c => c.name) });
}

initDb().then(() => {
  server.listen(PORT, () => {
    console.log(`🎄 Семейный чат запущен: http://localhost:${PORT}`);
    console.log(`   Пароль: ${FAMILY_PASSWORD}`);
  });
}).catch(err => {
  console.error('DB init error:', err);
  process.exit(1);
});