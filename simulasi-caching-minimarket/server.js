/**
 * SIMULASI CACHING - KELOMPOK 3
 * Studi Kasus: Manajemen Inventori & Kasir Minimarket (K3-Mart)
 * Jalankan: node server.js atau docker compose up --build
 * Akses: http://localhost:3000
 */

const express = require('express');
const redis = require('redis');
const path = require('path');

const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// ============================================================
// KONEKSI REDIS
// ============================================================
let redisClient;
let redisConnected = false;

// Database Utama Minimarket (Simulasi In-Memory)
const simulatedDatabase = {
  "item_1001": { barcode: "1001", name: "Indomie Goreng Spesial", price: 3500, stock: 120, category: "Makanan" },
  "item_1002": { barcode: "1002", name: "Minyak Goreng Bimoli 2L", price: 38000, stock: 45, category: "Kebutuhan Dapur" },
  "item_1003": { barcode: "1003", name: "Susu UHT Ultra Milk 1L", price: 18500, stock: 60, category: "Minuman" },
  "item_1004": { barcode: "1004", name: "Sabun Mandi Lifebuoy 75g", price: 4500, stock: 85, category: "Perawatan Tubuh" },
  "item_1005": { barcode: "1005", name: "Air Mineral Aqua 600ml", price: 3000, stock: 200, category: "Minuman" },
  "user_kasir_1": { id: "KSR01", name: "Futri Ayu", role: "Kasir Utama" },
  "user_kasir_2": { id: "KSR02", name: "Fadilah Hazimah", role: "Kasir Shift 2" },
};

// Log aktivitas cache
const cacheLog = [];

function addLog(type, key, message, duration = null) {
  const entry = {
    time: new Date().toLocaleTimeString('id-ID'),
    type,   // HIT, MISS, WRITE, EVICT, INVALIDATE
    key,
    message,
    duration
  };
  cacheLog.unshift(entry);
  if (cacheLog.length > 50) cacheLog.pop();
}

// Simulasi delay pembacaan Harddisk/Database Minimarket asli (200-500ms)
function simulateDBQuery(key) {
  return new Promise((resolve) => {
    const delay = Math.floor(Math.random() * 300) + 200;
    setTimeout(() => {
      resolve({ data: simulatedDatabase[key] || null, duration: delay });
    }, delay);
  });
}

// Route: Status Koneksi
app.get('/api/status', (req, res) => {
  res.json({
    redis: redisConnected,
    database: 'Simulasi DB Minimarket (In-Memory)',
    logCount: cacheLog.length
  });
});

// ============================================================
// STRATEGI 1: CACHE ASIDE (Scanning Barcode Produk di Kasir)
// ============================================================
app.get('/api/cache-aside/:key', async (req, res) => {
  const { key } = req.params;
  const ttl = parseInt(req.query.ttl) || 30;
  const start = Date.now();

  if (!redisConnected) {
    return res.json({ error: 'Redis tidak terkoneksi. Nyalakan mesin Redis terlebih dahulu.' });
  }

  try {
    // Cari data produk di Redis terlebih dahulu
    const cached = await redisClient.get(key);

    if (cached) {
      // CACHE HIT - Scanning Barcode Instan!
      const duration = Date.now() - start;
      addLog('HIT', key, `[Scan Kasir] HIT - Data barang ditemukan di Redis`, duration);
      return res.json({
        strategy: 'Cache Aside (Lazy Loading)',
        result: 'CACHE HIT ✅ (Sangat Cepat)',
        source: 'Redis In-Memory',
        data: JSON.parse(cached),
        duration: `${duration}ms`,
        ttl_remaining: await redisClient.ttl(key)
      });
    }

    // CACHE MISS - Harus query ke harddisk database
    addLog('MISS', key, `[Scan Kasir] MISS - Mencari ke Database Gudang...`);
    const dbResult = await simulateDBQuery(key);

    if (!dbResult.data) {
      return res.json({ strategy: 'Cache Aside', result: 'Barang Tidak Terdaftar ❌', key });
    }

    // Simpan ke Redis biar scan berikutnya instan
    await redisClient.setEx(key, ttl, JSON.stringify(dbResult.data));

    const duration = Date.now() - start;
    addLog('MISS', key, `[Scan Kasir] MISS -> Data disimpan ke cache (TTL: ${ttl}s)`, duration);

    return res.json({
      strategy: 'Cache Aside (Lazy Loading)',
      result: 'CACHE MISS ❌ -> Data diambil dari DB & disalin ke Cache',
      source: 'Database Minimarket',
      data: dbResult.data,
      duration: `${duration}ms`,
      db_query_time: `${dbResult.duration}ms`,
      ttl: `${ttl} detik`
    });

  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
// STRATEGI 2: WRITE THROUGH (Restock / Pasokan Barang Datang)
// ============================================================
app.post('/api/write-through', async (req, res) => {
  const { key, data, ttl = 60 } = req.body;
  const start = Date.now();

  if (!redisConnected) return res.json({ error: 'Redis tidak terkoneksi.' });

  try {
    // 1. Tulis ke Database Gudang Utama
    simulatedDatabase[key] = data;
    const dbTime = Math.floor(Math.random() * 100) + 50;
    await new Promise(r => setTimeout(r, dbTime));

    // 2. Tulis secara bersamaan ke Redis Cache
    await redisClient.setEx(key, ttl, JSON.stringify(data));

    const duration = Date.now() - start;
    addLog('WRITE', key, `[Restock] Write Through - Stok terupdate di DB + Cache`, duration);

    res.json({
      strategy: 'Write Through',
      result: 'Restock Sukses! Data Sinkron di DB Gudang dan Cache Kasir ✅',
      key,
      data,
      duration: `${duration}ms`,
      db_write: `${dbTime}ms`,
      cache_ttl: `${ttl} detik`,
      note: 'Aman untuk manajemen stok critical agar kasir tidak menjual barang kosong.'
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
// STRATEGI 3: WRITE BACK (Transaksi Pembayaran Penulisan Struk/Nota)
// ============================================================
const pendingTransactionQueue = [];

app.post('/api/write-back', async (req, res) => {
  const { key, data, ttl = 60 } = req.body;
  const start = Date.now();

  if (!redisConnected) return res.json({ error: 'Redis tidak terkoneksi.' });

  try {
    // 1. Catat ke cache dulu agar antrean kasir tidak macet total
    await redisClient.setEx(key, ttl, JSON.stringify(data));
    pendingTransactionQueue.push({ key, data, time: new Date().toLocaleTimeString('id-ID') });

    const duration = Date.now() - start;
    addLog('WRITE', key, `[Transaksi] Write Back - Nota tersimpan di Cache, Sinkronisasi DB dijadwalkan`, duration);

    // 2. Asinkron: Sync ke Database utama minimarket 4 detik kemudian
    setTimeout(() => {
      simulatedDatabase[key] = data;
      addLog('WRITE', key, `[Asinkron Sync] Write Back - Nota Transaksi sukses dibukukan ke DB`, null);
      const idx = pendingTransactionQueue.findIndex(q => q.key === key);
      if (idx > -1) pendingTransactionQueue.splice(idx, 1);
    }, 4000);

    res.json({
      strategy: 'Write Back (Write Behind)',
      result: 'Transaksi Kasir Berhasil Dicetak! ✅ (Menunggu Sync DB 4 detik)',
      key,
      data,
      duration: `${duration}ms`,
      cache_ttl: `${ttl} detik`,
      queue_pending_count: pendingTransactionQueue.length,
      note: 'Sangat cocok untuk jam sibuk minimarket (rush hour) agar kasir bekerja kilat.'
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
// CACHE INVALIDATION (Perubahan Harga Promo / Diskon Dadakan)
// ============================================================
app.delete('/api/invalidate/:key', async (req, res) => {
  const { key } = req.params;

  if (!redisConnected) return res.json({ error: 'Redis tidak terkoneksi.' });

  try {
    const deleted = await redisClient.del(key);
    addLog('INVALIDATE', key, `[Promo/Update] Cache barang dihapus supaya kasir reload harga baru`);

    res.json({
      action: 'Cache Invalidation',
      key,
      deleted: deleted === 1,
      message: deleted === 1
        ? `Cache barang "${key}" berhasil dibuang. Scan berikutnya dipaksa mengambil harga terbaru dari DB.`
        : `Barang "${key}" memang tidak ada di cache.`
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// API Helper lainnya
app.get('/api/cache-keys', async (req, res) => {
  if (!redisConnected) return res.json({ error: 'Redis tidak terkoneksi.' });
  try {
    const keys = await redisClient.keys('*');
    const details = [];
    for (const k of keys) {
      const ttl = await redisClient.ttl(k);
      const val = await redisClient.get(k);
      details.push({ key: k, ttl_remaining: `${ttl}s`, data: val ? JSON.parse(val) : null });
    }
    res.json({ total_keys: keys.length, cache_contents: details });
  } catch (err) { res.status(500).json({ error: err.message }); }
});

app.get('/api/logs', (req, res) => res.json({ logs: cacheLog }));

app.delete('/api/flush', async (req, res) => {
  if (!redisConnected) return res.json({ error: 'Redis tidak terkoneksi.' });
  await redisClient.flushAll();
  addLog('EVICT', '*', 'Toko Tutup: Seluruh cache kasir di-flush');
  res.json({ message: 'Semua cache kasir dibersihkan ✅' });
});

app.get('/api/database', (req, res) => res.json({ database: simulatedDatabase }));

app.get('/api/benchmark/:key', async (req, res) => {
  const { key } = req.params;
  if (!redisConnected) return res.json({ error: 'Redis tidak terkoneksi.' });

  const results = { key, rounds: [] };
  for (let i = 1; i <= 3; i++) {
    const dbStart = Date.now();
    await simulateDBQuery(key);
    const dbTime = Date.now() - dbStart;

    const cacheStart = Date.now();
    let cacheHit = false;
    const cached = await redisClient.get(key);
    if (cached) cacheHit = true;
    else {
      const db = await simulateDBQuery(key);
      if (db.data) await redisClient.setEx(key, 30, JSON.stringify(db.data));
    }
    const cacheTime = Date.now() - cacheStart;

    results.rounds.push({
      round: i,
      db_time: `${dbTime}ms`,
      cache_time: `${cacheTime}ms`,
      cache_hit: cacheHit,
      speedup: `${Math.round(dbTime / Math.max(cacheTime, 1))}x lebih cepat`
    });
  }
  res.json(results);
});

// Start Server
async function start() {
  try {
    redisClient = redis.createClient({ url: process.env.REDIS_URL || 'redis://localhost:6379' });
    redisClient.on('error', (err) => { redisConnected = false; });
    await redisClient.connect();
    redisConnected = true;
    console.log('✅ Redis Minimarket Terkoneksi!');
  } catch (err) {
    console.log('⚠️ Redis tidak aktif, jalankan manual lewat `redis-server`');
  }

  const PORT = 3000;
  app.listen(PORT, () => {
    console.log(`🚀 Aplikasi Minimarket K3-Mart berjalan di http://localhost:${PORT}`);
  });
}
start();