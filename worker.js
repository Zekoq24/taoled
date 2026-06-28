const { workerData, parentPort } = require('worker_threads');
const crypto  = require('crypto');
const ethers  = require('ethers');
const ecc     = require('tiny-secp256k1');
const { BIP32Factory } = require('bip32');
const bitcoin = require('bitcoinjs-lib');

bitcoin.initEccLib(ecc);
const bip32 = BIP32Factory(ecc);

const BATCH_SIZE    = workerData.batchSize;
const WORKER_IDX    = workerData.workerIndex;
const TOTAL_WORKERS = workerData.totalWorkers;

// ── Partition 2^32 seed space ─────────────────────────────────────────────────
const TOTAL_SEEDS = 0x100000000;
const RANGE_SIZE  = Math.ceil(TOTAL_SEEDS / TOTAL_WORKERS);
const RANGE_START = WORKER_IDX * RANGE_SIZE;
const RANGE_END   = Math.min(RANGE_START + RANGE_SIZE, TOTAL_SEEDS);

// Resume from saved position if available, else start from range beginning
const savedSeed   = workerData.savedSeed;
let   currentSeed = (savedSeed != null && savedSeed >= RANGE_START && savedSeed < RANGE_END)
  ? savedSeed
  : RANGE_START;

// ── MT19937 ───────────────────────────────────────────────────────────────────
const MT_N          = 624;
const MT_M          = 397;
const MT_MATRIX_A   = 0x9908b0df;
const MT_UPPER_MASK = 0x80000000;
const MT_LOWER_MASK = 0x7fffffff;
const _mt           = new Uint32Array(MT_N);
let   _mti          = MT_N;

function initMT(seed) {
  _mt[0] = seed >>> 0;
  for (let i = 1; i < MT_N; i++)
    _mt[i] = (Math.imul(1812433253, _mt[i - 1] ^ (_mt[i - 1] >>> 30)) + i) >>> 0;
  _mti = MT_N;
}

function nextMT() {
  if (_mti >= MT_N) {
    for (let i = 0; i < MT_N; i++) {
      const y = ((_mt[i] & MT_UPPER_MASK) | (_mt[(i + 1) % MT_N] & MT_LOWER_MASK)) >>> 0;
      _mt[i] = (_mt[(i + MT_M) % MT_N] ^ (y >>> 1)) >>> 0;
      if (y & 1) _mt[i] = (_mt[i] ^ MT_MATRIX_A) >>> 0;
    }
    _mti = 0;
  }
  let y = _mt[_mti++];
  y ^= y >>> 11;
  y ^= (y << 7)  & 0x9d2c5680;
  y ^= (y << 15) & 0xefc60000;
  y ^= y >>> 18;
  return y >>> 0;
}

// ── EXACT libbitcoin pseudo_random::next() — GNU libstdc++ scaling ────────────
const LB_SCALING = 16777215;
const LB_PAST    = 4294967040;

function nextByte() {
  let r;
  do { r = nextMT(); } while (r >= LB_PAST);
  return Math.floor(r / LB_SCALING);
}

function libbitcoinEntropy(seedVal, numBytes) {
  initMT(seedVal >>> 0);
  const buf = new Uint8Array(numBytes);
  for (let i = 0; i < numBytes; i++) buf[i] = nextByte();
  return buf;
}

// ── BTC address derivation — async PBKDF2 ────────────────────────────────────
const MNEMONIC_SALT = Buffer.from('mnemonic', 'utf8');

function pbkdf2Async(phrase) {
  return new Promise((resolve, reject) =>
    crypto.pbkdf2(Buffer.from(phrase, 'utf8'), MNEMONIC_SALT, 2048, 64, 'sha512',
      (err, key) => err ? reject(err) : resolve(key))
  );
}

async function deriveBTC(phrase) {
  const seed = await pbkdf2Async(phrase);
  const root = bip32.fromSeed(seed);

  const legNode = root.derivePath("m/44'/0'/0'/0/0");
  const shNode  = root.derivePath("m/49'/0'/0'/0/0");
  const natNode = root.derivePath("m/84'/0'/0'/0/0");

  const p2pkh  = bitcoin.payments.p2pkh({ pubkey: Buffer.from(legNode.publicKey) });
  const p2sh   = bitcoin.payments.p2sh({ redeem: bitcoin.payments.p2wpkh({ pubkey: Buffer.from(shNode.publicKey) }) });
  const p2wpkh = bitcoin.payments.p2wpkh({ pubkey: Buffer.from(natNode.publicKey) });

  return {
    mnemonic:     phrase,
    wif:          legNode.toWIF(),
    privHex:      Buffer.from(legNode.privateKey).toString('hex'),
    legacy:       p2pkh.address,
    segwit:       p2sh.address,
    nativeSegwit: p2wpkh.address,
  };
}

// ── Batch: كل الـ seeds تُحسب بالتوازي الكامل عبر UV thread pool ──────────────
async function generateBatch() {
  const tasks = [];

  for (let i = 0; i < BATCH_SIZE; i++) {
    if (currentSeed >= RANGE_END) currentSeed = RANGE_START;
    const seed = currentSeed++;

    for (const numBytes of [16, 24, 32]) {
      tasks.push(
        (async () => {
          try {
            const entropy = libbitcoinEntropy(seed, numBytes);
            const phrase  = ethers.Mnemonic.entropyToPhrase(entropy);
            return await deriveBTC(phrase);
          } catch (e) {
            if (!generateBatch._errLogged) {
              generateBatch._errLogged = true;
              process.stderr.write(`[worker ${WORKER_IDX}] error: ${e.message}\n`);
            }
            return null;
          }
        })()
      );
    }
  }

  const results = await Promise.all(tasks);
  const wallets = results.filter(Boolean);

  parentPort.postMessage({ wallets, seed: currentSeed, workerIdx: WORKER_IDX });
}

parentPort.on('message', msg => { if (msg === 'next') generateBatch(); });
generateBatch();
