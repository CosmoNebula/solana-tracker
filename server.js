const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const path = require('path');
const db = require('./database');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

const HELIUS_API_KEY = '80a72415-f970-49e2-8eaf-55053d0d3afb';
const HELIUS_WS_URL = `wss://mainnet.helius-rpc.com/?api-key=${HELIUS_API_KEY}`;
const HELIUS_REST_URL = `https://mainnet.helius-rpc.com/?api-key=${HELIUS_API_KEY}`;
const PUMPFUN_WS_URL = 'wss://pumpportal.fun/api/data';

const PORT = process.env.PORT || 3000;

app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// --- REST API ---

app.get('/api/wallets', (req, res) => {
  res.json(db.getWallets.all());
});

app.post('/api/wallets', (req, res) => {
  const { address, nickname } = req.body;
  if (!address) return res.status(400).json({ error: 'Address required' });
  db.addWallet.run(address, nickname || address.slice(0, 8));
  subscribeToWallet(address);
  broadcastToClients({ type: 'wallet_added', wallet: { address, nickname: nickname || address.slice(0, 8) } });
  res.json({ success: true });
});

app.delete('/api/wallets/:address', (req, res) => {
  db.removeWallet.run(req.params.address);
  reconnectHelius();
  broadcastToClients({ type: 'wallet_removed', address: req.params.address });
  res.json({ success: true });
});

app.get('/api/coins', (req, res) => {
  res.json(db.getCoins.all());
});

app.get('/api/activity', (req, res) => {
  const limit = parseInt(req.query.limit) || 100;
  res.json(db.getActivity.all(limit));
});

app.get('/api/activity/coin/:mint', (req, res) => {
  res.json(db.getActivityByCoin.all(req.params.mint));
});

app.get('/api/activity/wallet/:address', (req, res) => {
  res.json(db.getActivityByWallet.all(req.params.address));
});

// --- WebSocket clients (browser) ---

const clients = new Set();

wss.on('connection', (ws) => {
  clients.add(ws);
  ws.on('close', () => clients.delete(ws));
});

function broadcastToClients(data) {
  const msg = JSON.stringify(data);
  for (const client of clients) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(msg);
    }
  }
}

// --- Helius WebSocket (wallet monitoring) ---

let heliusWs = null;
let heliusReconnectTimer = null;

function connectHelius() {
  if (heliusWs) {
    heliusWs.removeAllListeners();
    heliusWs.close();
  }

  const wallets = db.getWallets.all();
  if (wallets.length === 0) {
    console.log('[Helius] No wallets to track');
    return;
  }

  console.log(`[Helius] Connecting to monitor ${wallets.length} wallets...`);
  heliusWs = new WebSocket(HELIUS_WS_URL);

  heliusWs.on('open', () => {
    console.log('[Helius] Connected');
    for (const wallet of wallets) {
      subscribeToWalletOnConnection(wallet.address);
    }
  });

  heliusWs.on('message', (data) => {
    try {
      const msg = JSON.parse(data.toString());
      if (msg.method === 'transactionNotification') {
        handleHeliusTransaction(msg.params.result);
      }
    } catch (e) {
      // Ignore parse errors (subscription confirmations, etc.)
    }
  });

  heliusWs.on('close', () => {
    console.log('[Helius] Disconnected, reconnecting in 5s...');
    heliusReconnectTimer = setTimeout(connectHelius, 5000);
  });

  heliusWs.on('error', (err) => {
    console.error('[Helius] Error:', err.message);
  });
}

function subscribeToWalletOnConnection(address) {
  if (!heliusWs || heliusWs.readyState !== WebSocket.OPEN) return;

  heliusWs.send(JSON.stringify({
    jsonrpc: '2.0',
    id: Date.now(),
    method: 'transactionSubscribe',
    params: [
      { accountInclude: [address] },
      {
        commitment: 'confirmed',
        encoding: 'jsonParsed',
        transactionDetails: 'full',
        maxSupportedTransactionVersion: 0,
      },
    ],
  }));
  console.log(`[Helius] Subscribed to ${address.slice(0, 8)}...`);
}

function subscribeToWallet(address) {
  if (!heliusWs || heliusWs.readyState !== WebSocket.OPEN) {
    connectHelius();
    return;
  }
  subscribeToWalletOnConnection(address);
}

function reconnectHelius() {
  clearTimeout(heliusReconnectTimer);
  connectHelius();
}

async function handleHeliusTransaction(tx) {
  try {
    const signature = tx.signature;
    const wallets = db.getWallets.all().map(w => w.address);

    // Use Helius enhanced API to parse the transaction
    const parsed = await fetchParsedTransaction(signature);
    if (!parsed) return;

    processTransaction(parsed, wallets);
  } catch (e) {
    console.error('[Helius] Error handling tx:', e.message);
  }
}

async function fetchParsedTransaction(signature) {
  try {
    const res = await fetch(`https://api.helius.xyz/v0/transactions/?api-key=${HELIUS_API_KEY}`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ transactions: [signature] }),
    });
    const data = await res.json();
    return data[0] || null;
  } catch (e) {
    console.error('[Helius] Parse error:', e.message);
    return null;
  }
}

function processTransaction(tx, trackedWallets) {
  if (!tx) return;

  const type = tx.type;
  const source = tx.source;
  const sig = tx.signature;
  const desc = tx.description || '';

  // Look for swap/trade events
  if (type === 'SWAP' || type === 'TRANSFER' || source === 'PUMP_FUN' || source === 'RAYDIUM' || source === 'JUPITER') {
    const events = tx.events || {};
    const swap = events.swap;

    if (swap) {
      const nativeInput = swap.nativeInput;
      const nativeOutput = swap.nativeOutput;
      const tokenInputs = swap.tokenInputs || [];
      const tokenOutputs = swap.tokenOutputs || [];

      for (const wallet of trackedWallets) {
        // Wallet bought a token (SOL -> Token)
        if (nativeInput && nativeInput.account === wallet && tokenOutputs.length > 0) {
          const token = tokenOutputs[0];
          const solAmount = nativeInput.amount / 1e9;
          const tokenAmount = token.rawTokenAmount.tokenAmount / Math.pow(10, token.rawTokenAmount.decimals);
          const mint = token.mint;

          recordActivity(wallet, mint, 'BUY', solAmount, tokenAmount, sig, tx);
        }

        // Wallet sold a token (Token -> SOL)
        if (nativeOutput && nativeOutput.account === wallet && tokenInputs.length > 0) {
          const token = tokenInputs[0];
          const solAmount = nativeOutput.amount / 1e9;
          const tokenAmount = token.rawTokenAmount.tokenAmount / Math.pow(10, token.rawTokenAmount.decimals);
          const mint = token.mint;

          recordActivity(wallet, mint, 'SELL', solAmount, tokenAmount, sig, tx);
        }
      }
    }

    // Handle token transfers between tracked wallets and new tokens
    const tokenTransfers = tx.tokenTransfers || [];
    if (!swap && tokenTransfers.length > 0) {
      for (const transfer of tokenTransfers) {
        for (const wallet of trackedWallets) {
          if (transfer.toUserAccount === wallet) {
            recordActivity(wallet, transfer.mint, 'RECEIVE', 0, transfer.tokenAmount, sig, tx);
          }
          if (transfer.fromUserAccount === wallet) {
            recordActivity(wallet, transfer.mint, 'SEND', 0, transfer.tokenAmount, sig, tx);
          }
        }
      }
    }
  }

  // Detect token creation (pump.fun launch)
  if (type === 'CREATE' || type === 'INIT_MINT' || desc.toLowerCase().includes('create')) {
    for (const wallet of trackedWallets) {
      if (tx.feePayer === wallet) {
        const accounts = tx.accountData || [];
        for (const acc of accounts) {
          if (acc.tokenBalanceChanges && acc.tokenBalanceChanges.length > 0) {
            const mint = acc.tokenBalanceChanges[0].mint;
            if (mint) {
              recordActivity(wallet, mint, 'LAUNCH', 0, 0, sig, tx);
            }
          }
        }
      }
    }
  }
}

function recordActivity(walletAddress, mint, type, solAmount, tokenAmount, signature, tx) {
  // Auto-track the coin
  const existingCoin = db.getCoin.get(mint);
  if (!existingCoin) {
    const name = extractTokenName(tx, mint) || mint.slice(0, 12) + '...';
    const symbol = extractTokenSymbol(tx, mint) || '???';
    const isPumpFun = (tx.source === 'PUMP_FUN') ? 1 : 0;
    db.addCoin.run(mint, name, symbol, walletAddress, isPumpFun);

    // Subscribe to this coin on pump.fun if applicable
    if (isPumpFun) subscribeToPumpCoin(mint);

    broadcastToClients({
      type: 'new_coin',
      coin: { mint, name, symbol, discovered_by: walletAddress, is_pump_fun: isPumpFun },
    });
    console.log(`[Tracker] New coin discovered: ${symbol} (${mint.slice(0, 8)}...) via ${type}`);
  }

  // Record the activity
  db.addActivity.run(walletAddress, mint, type, solAmount, tokenAmount, signature);

  const wallet = db.getWallets.all().find(w => w.address === walletAddress);
  const coin = db.getCoin.get(mint);

  const activityData = {
    type: 'activity',
    activity: {
      wallet_address: walletAddress,
      nickname: wallet?.nickname || walletAddress.slice(0, 8),
      mint,
      coin_name: coin?.name || mint.slice(0, 12),
      symbol: coin?.symbol || '???',
      activity_type: type,
      sol_amount: solAmount,
      token_amount: tokenAmount,
      signature,
      timestamp: new Date().toISOString(),
    },
  };

  broadcastToClients(activityData);
  console.log(`[Tracker] ${wallet?.nickname || walletAddress.slice(0, 8)} ${type} ${coin?.symbol || mint.slice(0, 8)} | ${solAmount.toFixed(4)} SOL`);
}

function extractTokenName(tx, mint) {
  // Try to get token name from Helius parsed data
  if (tx.tokenTransfers) {
    for (const t of tx.tokenTransfers) {
      if (t.mint === mint && t.tokenName) return t.tokenName;
    }
  }
  return null;
}

function extractTokenSymbol(tx, mint) {
  if (tx.tokenTransfers) {
    for (const t of tx.tokenTransfers) {
      if (t.mint === mint && t.tokenSymbol) return t.tokenSymbol;
    }
  }
  return null;
}

// --- Pump.fun WebSocket ---

let pumpWs = null;
let pumpReconnectTimer = null;
const pumpSubscribedCoins = new Set();

function connectPumpFun() {
  if (pumpWs) {
    pumpWs.removeAllListeners();
    pumpWs.close();
  }

  console.log('[Pump.fun] Connecting...');
  pumpWs = new WebSocket(PUMPFUN_WS_URL);

  pumpWs.on('open', () => {
    console.log('[Pump.fun] Connected');

    // Subscribe to new token events to catch wallet launches
    pumpWs.send(JSON.stringify({ method: 'subscribeNewToken' }));

    // Re-subscribe to tracked coins
    for (const mint of pumpSubscribedCoins) {
      subscribeToPumpCoin(mint);
    }
  });

  pumpWs.on('message', (data) => {
    try {
      const msg = JSON.parse(data.toString());
      handlePumpMessage(msg);
    } catch (e) {
      // ignore
    }
  });

  pumpWs.on('close', () => {
    console.log('[Pump.fun] Disconnected, reconnecting in 5s...');
    pumpReconnectTimer = setTimeout(connectPumpFun, 5000);
  });

  pumpWs.on('error', (err) => {
    console.error('[Pump.fun] Error:', err.message);
  });
}

function subscribeToPumpCoin(mint) {
  pumpSubscribedCoins.add(mint);
  if (pumpWs && pumpWs.readyState === WebSocket.OPEN) {
    pumpWs.send(JSON.stringify({
      method: 'subscribeTokenTrade',
      keys: [mint],
    }));
    console.log(`[Pump.fun] Subscribed to trades for ${mint.slice(0, 8)}...`);
  }
}

function handlePumpMessage(msg) {
  const wallets = db.getWallets.all().map(w => w.address);

  // New token created
  if (msg.txType === 'create') {
    if (wallets.includes(msg.traderPublicKey)) {
      const mint = msg.mint;
      db.addCoin.run(mint, msg.name || '???', msg.symbol || '???', msg.traderPublicKey, 1);
      subscribeToPumpCoin(mint);

      broadcastToClients({
        type: 'new_coin',
        coin: {
          mint,
          name: msg.name,
          symbol: msg.symbol,
          discovered_by: msg.traderPublicKey,
          is_pump_fun: 1,
        },
      });

      const wallet = db.getWallets.all().find(w => w.address === msg.traderPublicKey);
      console.log(`[Pump.fun] 🚀 ${wallet?.nickname} LAUNCHED ${msg.symbol} (${mint.slice(0, 8)}...)`);

      broadcastToClients({
        type: 'activity',
        activity: {
          wallet_address: msg.traderPublicKey,
          nickname: wallet?.nickname || msg.traderPublicKey.slice(0, 8),
          mint,
          coin_name: msg.name,
          symbol: msg.symbol,
          activity_type: 'LAUNCH',
          sol_amount: msg.solAmount || 0,
          token_amount: msg.tokenAmount || 0,
          signature: msg.signature || '',
          timestamp: new Date().toISOString(),
        },
      });
    }
  }

  // Trade on a tracked coin by a tracked wallet
  if (msg.txType === 'buy' || msg.txType === 'sell') {
    if (wallets.includes(msg.traderPublicKey)) {
      const mint = msg.mint;
      const type = msg.txType === 'buy' ? 'BUY' : 'SELL';
      const solAmount = (msg.solAmount || 0) / 1e9;
      const tokenAmount = msg.tokenAmount || 0;

      recordActivity(msg.traderPublicKey, mint, type, solAmount, tokenAmount, msg.signature || '', {
        source: 'PUMP_FUN',
        tokenTransfers: [],
      });
    }
  }
}

// --- Load existing pump.fun coins on startup ---

function loadExistingPumpCoins() {
  const coins = db.getCoins.all();
  for (const coin of coins) {
    if (coin.is_pump_fun) {
      pumpSubscribedCoins.add(coin.mint);
    }
  }
}

// --- Start ---

server.listen(PORT, '0.0.0.0', () => {
  console.log(`[Server] Running on http://0.0.0.0:${PORT}`);
  loadExistingPumpCoins();
  connectHelius();
  connectPumpFun();
});
