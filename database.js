const Database = require('better-sqlite3');
const path = require('path');

const db = new Database(path.join(__dirname, 'tracker.db'));

db.pragma('journal_mode = WAL');

db.exec(`
  CREATE TABLE IF NOT EXISTS wallets (
    address TEXT PRIMARY KEY,
    nickname TEXT,
    added_at TEXT DEFAULT (datetime('now'))
  );

  CREATE TABLE IF NOT EXISTS tracked_coins (
    mint TEXT PRIMARY KEY,
    name TEXT,
    symbol TEXT,
    discovered_at TEXT DEFAULT (datetime('now')),
    discovered_by TEXT,
    is_pump_fun INTEGER DEFAULT 0,
    FOREIGN KEY (discovered_by) REFERENCES wallets(address)
  );

  CREATE TABLE IF NOT EXISTS activity (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    wallet_address TEXT,
    mint TEXT,
    type TEXT,
    sol_amount REAL,
    token_amount REAL,
    signature TEXT UNIQUE,
    timestamp TEXT DEFAULT (datetime('now')),
    FOREIGN KEY (wallet_address) REFERENCES wallets(address),
    FOREIGN KEY (mint) REFERENCES tracked_coins(mint)
  );
`);

const addWallet = db.prepare('INSERT OR IGNORE INTO wallets (address, nickname) VALUES (?, ?)');
const removeWallet = db.prepare('DELETE FROM wallets WHERE address = ?');
const getWallets = db.prepare('SELECT * FROM wallets ORDER BY added_at DESC');

const addCoin = db.prepare(`
  INSERT OR IGNORE INTO tracked_coins (mint, name, symbol, discovered_by, is_pump_fun)
  VALUES (?, ?, ?, ?, ?)
`);
const getCoins = db.prepare('SELECT * FROM tracked_coins ORDER BY discovered_at DESC');
const getCoin = db.prepare('SELECT * FROM tracked_coins WHERE mint = ?');

const addActivity = db.prepare(`
  INSERT OR IGNORE INTO activity (wallet_address, mint, type, sol_amount, token_amount, signature)
  VALUES (?, ?, ?, ?, ?, ?)
`);
const getActivity = db.prepare(`
  SELECT a.*, w.nickname, tc.symbol, tc.name as coin_name
  FROM activity a
  LEFT JOIN wallets w ON a.wallet_address = w.address
  LEFT JOIN tracked_coins tc ON a.mint = tc.mint
  ORDER BY a.timestamp DESC
  LIMIT ?
`);
const getActivityByCoin = db.prepare(`
  SELECT a.*, w.nickname
  FROM activity a
  LEFT JOIN wallets w ON a.wallet_address = w.address
  WHERE a.mint = ?
  ORDER BY a.timestamp DESC
`);
const getActivityByWallet = db.prepare(`
  SELECT a.*, tc.symbol, tc.name as coin_name
  FROM activity a
  LEFT JOIN tracked_coins tc ON a.mint = tc.mint
  WHERE a.wallet_address = ?
  ORDER BY a.timestamp DESC
`);

module.exports = {
  db,
  addWallet,
  removeWallet,
  getWallets,
  addCoin,
  getCoins,
  getCoin,
  addActivity,
  getActivity,
  getActivityByCoin,
  getActivityByWallet,
};
