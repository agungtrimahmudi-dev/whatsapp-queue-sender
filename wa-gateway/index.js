/* eslint-disable no-console */
// Baileys WhatsApp sender: reads a Supabase outbox queue and sends messages one at a time.
// - Pairing awal: jalankan `npm start`, scan QR yang tampil di terminal
//   dengan WhatsApp di HP nomor gateway KHUSUS (bukan nomor pribadi).
//   Sesi tersimpan di ./auth_info (HANYA di VPS, jangan di-commit).
// - Loop: ambil antrean wa_outbox status 'antre', kirim SATU PER SATU
//   dengan jeda (SEND_DELAY_MS), update status terkirim/gagal.
// - Reconnect otomatis saat putus; bila sesi berakhir, pairing ulang.
// - Gagal kirim TIDAK menghalangi registrasi/scan — QR tetap di layar.
//
// CATATAN PERBAIKAN (v1.1.0):
//  1. Loop polling dijalankan SEKALI di top-level, bukan di dalam start().
//     Versi lama memanggil start() rekursif saat reconnect sehingga setiap
//     reconnect menambah satu loop paralel (job bisa terkirim ganda).
//  2. Kirim hanya dilakukan bila socket benar-benar 'open'. Versi lama tetap
//     mengambil job saat belum tersambung; sendMessage melempar error dan
//     baris ditandai 'gagal' permanen padahal nomornya sehat.
//  3. Nomor dinormalisasi ke format internasional (08xx -> 628xx). JID
//     '0889...@s.whatsapp.net' tidak valid dan selalu gagal kirim.
//  4. printQRInTerminal dihapus (deprecated di Baileys 6.7.24); QR ditangani
//     lewat connection.update + qrcode-terminal.
//  5. Baris 'gagal' bisa dikembalikan ke 'antre' lewat `node index.js --requeue`.
require('dotenv').config();
const { default: makeWASocket, DisconnectReason, useMultiFileAuthState, fetchLatestBaileysVersion } = require('@whiskeysockets/baileys');
const { createClient } = require('@supabase/supabase-js');
const QRCode = require('qrcode');
const qrcodeTerminal = require('qrcode-terminal');
const pino = require('pino');
const path = require('path');
const fs = require('fs');

const SUPABASE_URL = process.env.SUPABASE_URL || '';
const SERVICE_KEY = process.env.SUPABASE_SERVICE_ROLE_KEY || '';
const SEND_DELAY_MS = Number(process.env.SEND_DELAY_MS || 8000);
const POLL_INTERVAL_MS = Number(process.env.POLL_INTERVAL_MS || 10000);
const EVENT_NAME = (process.env.EVENT_NAME || 'Sample Event').replace(/^["']|["']$/g, '');
const GATEWAY_NUMBER = String(process.env.GATEWAY_NUMBER || '').replace(/\D/g, '');

if (!SUPABASE_URL || !SERVICE_KEY) {
  console.error('SUPABASE_URL / SUPABASE_SERVICE_ROLE_KEY belum diisi di .env — gateway berhenti.');
  process.exit(1);
}

const supabase = createClient(SUPABASE_URL, SERVICE_KEY, { auth: { persistSession: false } });
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// State proses tunggal — dipakai loop dan handler koneksi.
const app = { sock: null, connected: false, starting: false, stopped: false };

function log(...a) { console.log(new Date().toISOString(), ...a); }

// 08xxxxxxxxxx / 8xxxxxxxxxx / +62 8xx -> 628xxxxxxxxx
function normalizeMsisdn(raw) {
  let n = String(raw || '').replace(/\D/g, '');
  if (!n) return null;
  if (n.startsWith('0')) n = '62' + n.slice(1);
  else if (n.startsWith('8')) n = '62' + n;
  else if (n.startsWith('620')) n = '62' + n.slice(3);
  // nomor Indonesia valid: 62 diikuti total 11-15 digit
  if (!/^62\d{9,13}$/.test(n)) return null;
  return n;
}

async function qrImageBuffer(qrToken) {
  // Gambar QR (PNG) untuk dilampirkan di pesan WA.
  return QRCode.toBuffer(`ABS-QR:${qrToken}`, { width: 512, margin: 2 });
}

async function processOutbox() {
  if (!app.connected || !app.sock) return; // jangan sentuh antrean saat belum tersambung

  const { data: jobs, error } = await supabase
    .from('wa_outbox')
    .select('*, participants(nama, qr_token)')
    .eq('status', 'antre')
    .order('created_at')
    .limit(5);
  if (error) { console.error('Gagal baca wa_outbox:', error.message); return; }

  for (const job of jobs || []) {
    if (!app.connected) { log('koneksi putus di tengah antrean — sisa job dibiarkan antre'); return; }

    const msisdn = normalizeMsisdn(job.nomor_wa);
    if (!msisdn) {
      console.error(`[gagal] nomor tidak valid: ${job.nomor_wa} (${job.id})`);
      await supabase.from('wa_outbox').update({
        status: 'gagal',
        pesan_error: `nomor_wa tidak valid: ${String(job.nomor_wa).slice(0, 40)}`,
        percobaan: (job.percobaan || 0) + 1,
      }).eq('id', job.id);
      continue;
    }

    const to = `${msisdn}@s.whatsapp.net`;
    const nama = job.participants?.nama || 'Peserta';
    const qrToken = job.participants?.qr_token;
    try {
      const caption = `Halo ${nama},\n\nIni QR kehadiran kamu untuk *${EVENT_NAME}* (Office Kota Sample City).\n\nTunjukkan QR ini ke panitia di pintu masuk untuk di-scan. Simpan gambar ini, atau login di web absensi dengan nomor WA + PIN / email + password untuk menampilkan QR lagi.\n\nJangan bagikan QR ini ke orang lain.`;
      if (qrToken) {
        const buf = await qrImageBuffer(qrToken);
        await app.sock.sendMessage(to, { image: buf, caption, fileName: 'qr-kehadiran.png' });
      } else {
        await app.sock.sendMessage(to, { text: caption });
      }
      await supabase.from('wa_outbox').update({
        status: 'terkirim',
        sent_at: new Date().toISOString(),
        pesan_error: null,
        percobaan: (job.percobaan || 0) + 1,
      }).eq('id', job.id);
      log(`[terkirim] ${msisdn} (${job.id})`);
    } catch (e) {
      console.error(`[gagal] ${msisdn}:`, e.message);
      await supabase.from('wa_outbox').update({
        status: 'gagal',
        pesan_error: String(e.message).slice(0, 500),
        percobaan: (job.percobaan || 0) + 1,
      }).eq('id', job.id);
    }
    await sleep(SEND_DELAY_MS);
  }
}

async function start() {
  if (app.starting) { log('start() diabaikan — sudah ada proses koneksi berjalan'); return; }
  app.starting = true;
  try {
    const { state, saveCreds } = await useMultiFileAuthState(path.join(__dirname, 'auth_info'));
    let version;
    try { ({ version } = await fetchLatestBaileysVersion()); } catch { version = undefined; }

    const sock = makeWASocket({
      auth: state,
      version,
      logger: pino({ level: 'warn' }),
      markOnlineOnConnect: false,
      browser: ['Office Sample City Absensi', 'Chrome', '1.0.0'],
      // QR berlaku 120 detik per rotasi (bawaan 60/20 detik terlalu cepat untuk
      // dipindai dari chat). Total jendela = jumlah ref dari server x 120 detik.
      qrTimeout: 120000,
    });
    app.sock = sock;
    sock.ev.on('creds.update', saveCreds);

    // CATATAN: pairing code (requestPairingCode) TIDAK dipakai di sini.
    // Di Baileys 6.7.24 fungsi itu mengisi creds.me lebih dulu, sehingga saat
    // QR kedaluwarsa dan socket reconnect, socket.js:157 melihat creds.me ada
    // lalu memilih jalur LOGIN, bukan registrasi. WhatsApp membalas 401
    // loggedOut dan sesi jadi rusak permanen. Pakai QR murni saja.

    sock.ev.on('connection.update', async (u) => {
      const { connection, lastDisconnect, qr } = u;

      if (qr) {
        if (GATEWAY_NUMBER) log(`Pairing nomor gateway ${GATEWAY_NUMBER} — WhatsApp > Perangkat Tertaut > Tautkan Perangkat, scan QR di bawah.`);
        else log('Pairing awal: scan QR di bawah dengan WhatsApp nomor gateway.');
        qrcodeTerminal.generate(qr, { small: true });
        // Simpan juga sebagai PNG agar bisa dibuka/dipindai dari luar terminal.
        try {
          const dir = path.join(__dirname, 'qr');
          fs.mkdirSync(dir, { recursive: true });
          const stamp = new Date().toISOString().replace(/[:.]/g, '-');
          const out = path.join(dir, `qr-${stamp}.png`);
          fs.writeFileSync(out, await QRCode.toBuffer(qr, { width: 720, margin: 2 }));
          fs.writeFileSync(path.join(dir, 'latest.txt'), out + '\n');
          // String mentah QR — dipakai viewer lokal untuk render ulang real-time.
          fs.writeFileSync(path.join(dir, 'latest-raw.txt'), qr, 'utf8');
          log(`QR PNG: ${out}`);
        } catch (e) { console.error('Gagal menulis QR PNG:', e.message); }
      }

      if (connection === 'open') {
        app.connected = true;
        const me = sock.user?.id ? String(sock.user.id).split(':')[0].split('@')[0] : null;
        log(`Baileys terhubung${me ? ' sebagai ' + me : ''}. Gateway siap kirim antrean wa_outbox.`);
      }

      if (connection === 'close') {
        app.connected = false;
        const code = lastDisconnect?.error?.output?.statusCode;
        const loggedOut = code === DisconnectReason.loggedOut;
        log(`Koneksi putus (kode ${code}).`);
        if (loggedOut) {
          // JANGAN berhenti: proses yang berhenti hanya jadi zombie (PM2 tetap
          // bilang online tapi tidak pernah pairing lagi). Bersihkan kredensial
          // lalu mulai ulang supaya QR baru bisa dipindai.
          console.error('Sesi ditolak WhatsApp (401). Menyetel ulang kredensial dan memulai pairing baru.');
          try {
            fs.rmSync(path.join(__dirname, 'auth_info'), { recursive: true, force: true });
            fs.mkdirSync(path.join(__dirname, 'auth_info'), { recursive: true });
          } catch (e) { console.error('Gagal reset auth_info:', e.message); }
          app.starting = false;
          await sleep(3000);
          if (!app.stopped) start();
          return;
        }
        // Reconnect terpisah dari loop polling — tidak menambah loop baru.
        app.starting = false;
        await sleep(5000);
        if (!app.stopped) start();
      }
    });
  } finally {
    app.starting = false;
  }
}

async function requeueFailed() {
  const { data, error } = await supabase
    .from('wa_outbox').update({ status: 'antre', pesan_error: null })
    .eq('status', 'gagal').select('id');
  if (error) { console.error('Requeue gagal:', error.message); process.exit(1); }
  console.log(`Requeue: ${(data || []).length} baris 'gagal' dikembalikan ke 'antre'.`);
}

async function main() {
  if (process.argv.includes('--requeue')) { await requeueFailed(); return; }

  await start();

  // Loop polling tunggal — hidup sepanjang proses, tidak pernah diduplikasi.
  for (;;) {
    try { await processOutbox(); } catch (e) { console.error('Loop error:', e.message); }
    await sleep(POLL_INTERVAL_MS);
  }
}

for (const sig of ['SIGINT', 'SIGTERM']) {
  process.on(sig, () => { app.stopped = true; log(`${sig} diterima — gateway berhenti.`); process.exit(0); });
}
process.on('unhandledRejection', (e) => console.error('unhandledRejection:', e?.message || e));

main().catch((e) => { console.error(e); process.exit(1); });
