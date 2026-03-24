/**
 * Demonstrates wallet registration (required for all stream connections)
 * and copy trading with watch wallets.
 *
 * Demonstrates:
 * 1. Proving wallet ownership with prove_ownership (local Ed25519 signature).
 * 2. Registering the wallet with the LaserSell API.
 * 3. Connecting to the stream with connectWithWallets (register + connect in one step).
 * 4. Copy trading via watch wallets.
 *
 * Before running:
 * - Replace API key, wallet, and keypair placeholders.
 */
import { readFile } from "node:fs/promises";
import { Keypair } from "@solana/web3.js";
import {
  ExitApiClient,
  StreamClient,
  StrategyConfigBuilder,
  proveOwnership,
  signUnsignedTx,
  sendTransaction,
  sendTargetHeliusSender,
} from "@lasersell/lasersell-sdk";

async function main(): Promise<void> {
  const apiKey = "REPLACE_WITH_API_KEY";
  const keypairPath = "REPLACE_WITH_KEYPAIR_PATH";
  const watchWalletPubkey = "REPLACE_WITH_WATCH_WALLET_PUBKEY";

  // Load keypair
  const raw = await readFile(keypairPath, "utf8");
  const signer = Keypair.fromSecretKey(Uint8Array.from(JSON.parse(raw).map(Number)));
  const walletPubkey = signer.publicKey.toBase58();
  console.log(`Wallet: ${walletPubkey}`);

  // 1. Prove ownership (local, no network call)
  const proof = proveOwnership(signer);
  console.log("Wallet proof generated");

  // 2. Register wallet with the API
  const apiClient = ExitApiClient.withApiKey(apiKey);
  await apiClient.registerWallet(proof, "My Trading Wallet");
  console.log("Wallet registered");

  // 3. Build strategy with exit ladder
  const strategy = new StrategyConfigBuilder()
    .stopLossPct(10)
    .takeProfitLevels([
      { profit_pct: 25, sell_pct: 30, trailing_stop_pct: 0 },
      { profit_pct: 50, sell_pct: 50, trailing_stop_pct: 3 },
      { profit_pct: 100, sell_pct: 100, trailing_stop_pct: 5 },
    ])
    .liquidityGuard(true)
    .breakevenTrailPct(2)
    .build();

  // 4. Connect with registered wallet (convenience method)
  const streamClient = new StreamClient(apiKey);
  const session = await streamClient.connectWithWallets([proof], strategy, 120);
  console.log("Stream connected");

  // 5. Add a watch wallet for copy/mirror trading (optional)
  //
  // mirror_sell: true enables mirror selling — when the watched wallet sells,
  // the stream will auto-exit your mirrored position too.
  //
  // Mirror trading configuration is set via mirror_config on the StreamConfigure
  // object passed to connect(). Example fields:
  //   mirror_config: {
  //     max_positions_per_wallet: 3,   // max open mirror positions per watched wallet
  //     cooldown_sec: 30,              // seconds between mirror buys for the same mint
  //     skip_creator_tokens: true,     // skip tokens created by the watched wallet
  //     max_active_sol: 5.0,           // max SOL exposure across all mirror positions
  //     buy_slippage_bps: 500,         // slippage for mirror buy transactions
  //     min_liquidity_sol: 10.0,       // skip tokens with pool liquidity below this (null = no limit)
  //     max_entry_drift_pct: 15.0,     // skip if price drifted too far since watched wallet bought (null = no limit)
  //     max_consecutive_losses: 5,     // auto-disable wallet after N consecutive losses (null = no limit)
  //   }
  session.sender().updateWatchWallets([
    { pubkey: watchWalletPubkey, mirror_sell: true },
  ]);
  console.log(`Watching wallet: ${watchWalletPubkey}`);

  // 6. Event loop
  while (true) {
    const event = await session.recv();
    if (event === null) break;

    if (event.type === "position_opened") {
      console.log(`Position opened: ${event.handle.mint} (watched: ${event.message.watched ?? false})`);

      // Apply tighter strategy to copied positions
      if (event.message.watched) {
        session.sender().updatePositionStrategy(event.handle.position_id, {
          target_profit_pct: 30,
          stop_loss_pct: 8,
          trailing_stop_pct: 5,
        });
        console.log(`Tighter strategy set for copied position ${event.handle.position_id}`);
      }
    }

    if (event.type === "exit_signal_with_tx" && event.message.type === "exit_signal_with_tx") {
      const signed = signUnsignedTx(event.message.unsigned_tx_b64, signer);
      const signature = await sendTransaction(sendTargetHeliusSender(), signed);
      console.log(`Exit: ${signature}`);
    }

    // Mirror buy signal: the stream built a buy transaction for a token that a watched
    // wallet just bought. Sign it, submit it, then report the result back so the stream
    // can track the position.
    if (event.type === "mirror_buy_signal") {
      const signal = event.message;
      console.log(`Mirror buy signal: ${signal.mint} from ${signal.watched_wallet}`);
      try {
        const signed = signUnsignedTx(signal.unsigned_tx_b64, signer);
        const signature = await sendTransaction(sendTargetHeliusSender(), signed);
        console.log(`Mirror buy submitted: ${signature}`);
        session.sender().mirrorBuyResult(signal.mint, true);
      } catch (err) {
        console.error(`Mirror buy failed for ${signal.mint}:`, err);
        session.sender().mirrorBuyResult(signal.mint, false);
      }
    }

    // Mirror buy failed: the stream could not build a mirror buy transaction
    // (e.g., insufficient liquidity, unsupported market, cooldown active).
    if (event.type === "mirror_buy_failed") {
      const msg = event.message;
      console.warn(`Mirror buy failed: ${msg.mint} from ${msg.watched_wallet} — ${msg.reason}`);
    }

    // Mirror wallet auto-disabled: too many consecutive losses; the stream
    // stopped mirroring this wallet. Re-enable by calling updateWatchWallets.
    if (event.type === "mirror_wallet_auto_disabled") {
      const msg = event.message;
      console.warn(`Mirror wallet auto-disabled: ${msg.watched_wallet} — ${msg.reason} (losses: ${msg.loss_count})`);
    }
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
