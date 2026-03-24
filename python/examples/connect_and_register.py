"""Demonstrates wallet registration (required for all stream connections),
copy trading with watch wallets, and mirror trading.

Demonstrates:
1. Proving wallet ownership with prove_ownership (local Ed25519 signature).
2. Registering the wallet with the LaserSell API.
3. Connecting to the stream with connect_with_wallets.
4. Copy trading via watch wallets.
5. Per-position strategy overrides.
6. Mirror trading configuration and event handling.

Before running:
- Replace API key, wallet, and keypair placeholders.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

from solders.keypair import Keypair

from lasersell_sdk.exit_api import ExitApiClient, prove_ownership
from lasersell_sdk.stream.client import StreamClient, StreamConfigure, StrategyConfigBuilder
from lasersell_sdk.tx import SendTargetHeliusSender, send_transaction, sign_unsigned_tx


async def main() -> None:
    api_key = "REPLACE_WITH_API_KEY"
    keypair_path = Path("REPLACE_WITH_KEYPAIR_PATH")
    watch_wallet_pubkey = "REPLACE_WITH_WATCH_WALLET_PUBKEY"

    # Load keypair
    raw = json.loads(keypair_path.read_text(encoding="utf-8"))
    signer = Keypair.from_bytes(bytes(int(v) for v in raw))
    wallet_pubkey = str(signer.pubkey())
    print(f"Wallet: {wallet_pubkey}")

    # 1. Prove ownership (local, no network call)
    proof = prove_ownership(signer)
    print("Wallet proof generated")

    # 2. Register wallet with the API
    api_client = ExitApiClient.with_api_key(api_key)
    await api_client.register_wallet(proof, label="My Trading Wallet")
    print("Wallet registered")

    # 3. Build strategy with exit ladder
    strategy = (
        StrategyConfigBuilder()
        .stop_loss_pct(10.0)
        .take_profit_levels([
            {"profit_pct": 25, "sell_pct": 30, "trailing_stop_pct": 0},
            {"profit_pct": 50, "sell_pct": 50, "trailing_stop_pct": 3},
            {"profit_pct": 100, "sell_pct": 100, "trailing_stop_pct": 5},
        ])
        .liquidity_guard(True)
        .breakeven_trail_pct(2.0)
        .build()
    )

    # 4. Connect with registered wallet and mirror trading config.
    #
    # mirror_config controls how the stream handles mirror (copy) buys:
    #   - max_positions_per_wallet: max mirrored positions per watched wallet
    #   - cooldown_sec: minimum seconds between mirror buys for the same mint
    #   - skip_creator_tokens: skip tokens where the watched wallet is the creator
    #   - max_active_sol: max total SOL committed to active mirror positions
    #   - buy_slippage_bps: slippage tolerance for mirror buy transactions
    #   - min_liquidity_sol: skip tokens with pool liquidity below this threshold
    #   - max_entry_drift_pct: skip if price drifted more than this % since the watched buy
    #   - max_consecutive_losses: auto-disable a watched wallet after N consecutive losses
    #
    # mirror_sell on a watch wallet entry enables automatic sell mirroring for that wallet.
    stream_client = StreamClient(api_key)
    configure = StreamConfigure(
        wallet_pubkeys=[wallet_pubkey],
        strategy=strategy,
        deadline_timeout_sec=120,
        watch_wallets=[
            {"pubkey": watch_wallet_pubkey, "mirror_sell": True},
        ],
        mirror_config={
            "max_positions_per_wallet": 3,
            "cooldown_sec": 30,
            "skip_creator_tokens": True,
            "max_active_sol": 5.0,
            "buy_slippage_bps": 300,
            "min_liquidity_sol": 1.0,
            "max_entry_drift_pct": 10.0,
            "max_consecutive_losses": 5,
        },
    )
    session = await stream_client.connect(configure)
    print("Stream connected with mirror trading config")
    print(f"Watching wallet: {watch_wallet_pubkey}")

    # 5. Event loop
    while True:
        event = await session.recv()
        if event is None:
            break

        if event.type == "position_opened" and event.handle is not None:
            watched = getattr(event.message, "watched", False) or False
            print(f"Position opened: {event.handle.mint} (watched: {watched})")

            # Apply tighter strategy to copied positions
            if watched:
                session.sender().update_position_strategy(event.handle.position_id, {
                    "target_profit_pct": 30.0,
                    "stop_loss_pct": 8.0,
                    "trailing_stop_pct": 5.0,
                })
                print(f"Tighter strategy set for copied position {event.handle.position_id}")

        if event.type == "exit_signal_with_tx" and event.message.get("type") == "exit_signal_with_tx":
            signed = sign_unsigned_tx(event.message["unsigned_tx_b64"], signer)
            signature = await send_transaction(SendTargetHeliusSender(), signed)
            print(f"Exit: {signature}")

        # Mirror buy signal: the stream built a transaction for a mirrored buy.
        # Sign it, submit, and report back whether it succeeded.
        if event.type == "mirror_buy_signal":
            msg = event.message
            mint = msg["mint"]
            print(f"Mirror buy signal: {mint} from {msg['watched_wallet']}")
            try:
                signed = sign_unsigned_tx(msg["unsigned_tx_b64"], signer)
                signature = await send_transaction(SendTargetHeliusSender(), signed)
                print(f"Mirror buy submitted: {signature}")
                session.sender().mirror_buy_result(mint, success=True)
            except Exception as exc:
                print(f"Mirror buy failed to submit: {exc}")
                session.sender().mirror_buy_result(mint, success=False)

        # Mirror buy failed: the stream could not build the mirror buy transaction.
        if event.type == "mirror_buy_failed":
            msg = event.message
            print(f"Mirror buy failed for {msg['mint']} from {msg['watched_wallet']}: {msg['reason']}")

        # Mirror wallet auto-disabled: too many consecutive losses, wallet removed.
        if event.type == "mirror_wallet_auto_disabled":
            msg = event.message
            print(
                f"Watch wallet {msg['watched_wallet']} auto-disabled: "
                f"{msg['reason']} (losses: {msg['loss_count']})"
            )


if __name__ == "__main__":
    asyncio.run(main())
