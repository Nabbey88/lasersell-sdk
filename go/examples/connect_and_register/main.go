// Demonstrates wallet registration (required for all stream connections)
// and copy trading with watch wallets.
//
// Demonstrates:
// 1. Proving wallet ownership with ProveOwnership (local Ed25519 signature).
// 2. Registering the wallet with the LaserSell API.
// 3. Copy trading via watch wallets.
// 4. Per-position strategy overrides.
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/gagliardetto/solana-go"
	lasersell "github.com/lasersell/lasersell-sdk/go"
	"github.com/lasersell/lasersell-sdk/go/stream"
)

func main() {
	ctx := context.Background()

	apiKey := "REPLACE_WITH_API_KEY"
	keypairPath := "REPLACE_WITH_KEYPAIR_PATH"
	watchWalletPubkey := "REPLACE_WITH_WATCH_WALLET_PUBKEY"

	privateKey, err := solana.PrivateKeyFromSolanaKeygenFile(keypairPath)
	if err != nil {
		log.Fatalf("read keypair: %v", err)
	}

	// 1. Prove ownership (local, no network call)
	proof := lasersell.ProveOwnership(privateKey)
	fmt.Println("Wallet proof generated")

	// 2. Register wallet with the API
	apiClient := lasersell.NewExitAPIClientWithAPIKey(apiKey)
	if err := apiClient.RegisterWallet(ctx, proof, lasersell.Ptr("My Trading Wallet")); err != nil {
		log.Fatalf("register wallet: %v", err)
	}
	fmt.Println("Wallet registered")

	// 3. Build strategy with exit ladder
	strategy := stream.NewStrategyConfigBuilder().
		StopLossPct(10.0).
		TakeProfitLevels([]stream.TakeProfitLevelMsg{
			{TriggerPct: 25.0, SellPct: 30.0, TrailingAdjPct: 0.0},
			{TriggerPct: 50.0, SellPct: 50.0, TrailingAdjPct: 3.0},
			{TriggerPct: 100.0, SellPct: 100.0, TrailingAdjPct: 5.0},
		}).
		LiquidityGuard(true).
		BreakevenTrailPct(2.0).
		Build()

	// 4. Connect stream with mirror trading config
	streamClient := stream.NewStreamClient(apiKey)
	sendMode := "helius_sender"
	tipLamports := uint64(1000)
	session, err := stream.ConnectSession(ctx, streamClient, stream.StreamConfigure{
		WalletPubkeys:      []string{privateKey.PublicKey().String()},
		Strategy:           strategy,
		DeadlineTimeoutSec: 120,
		SendMode:           &sendMode,
		TipLamports:        &tipLamports,
		MirrorConfig: &stream.MirrorConfigMsg{
			MaxPositionsPerWallet: 3,
			CooldownSec:           10,
			SkipCreatorTokens:     true,
			MaxActiveSol:          5.0,
			BuySlippageBps:        500,
		},
	})
	if err != nil {
		log.Fatalf("connect stream: %v", err)
	}
	fmt.Println("Stream connected")

	// 5. Add a watch wallet for copy trading (optional — only needed if mirroring external wallets)
	//
	// Mirror trading configuration (set via MirrorConfig on StreamConfigure):
	//   - MaxPositionsPerWallet: max concurrent mirrored positions per watched wallet
	//   - CooldownSec: minimum seconds between mirror buys for the same mint
	//   - SkipCreatorTokens: skip tokens where the watched wallet is the creator
	//   - MaxActiveSol: max total SOL across all active mirrored positions
	//   - BuySlippageBps: slippage tolerance for mirror buy transactions
	//   - MinLiquiditySol: skip mirrors when pool liquidity is below this threshold
	//   - MaxEntryDriftPct: skip when current price drifts too far from watched entry
	//   - MaxConsecutiveLosses: auto-disable wallet after N consecutive losing mirrors
	//
	// When MirrorSell is true on a WatchWalletEntryMsg, the stream will also
	// mirror sell signals from the watched wallet (not just buys).
	sender := session.Sender()
	if err := sender.UpdateWatchWallets([]stream.WatchWalletEntryMsg{
		{Pubkey: watchWalletPubkey, MirrorSell: true},
	}); err != nil {
		log.Fatalf("update watch wallets: %v", err)
	}
	fmt.Printf("Watching wallet: %s\n", watchWalletPubkey)

	// 6. Event loop
	for {
		event, err := session.Recv(ctx)
		if err != nil {
			log.Fatal(err)
		}

		switch msg := event.Message.(type) {
		case stream.PositionOpenedServerMessage:
			fmt.Printf("Position opened: %s (watched: %v)\n", msg.Mint, msg.Watched)

			// Apply tighter strategy to copied positions
			if msg.Watched {
				if err := sender.UpdatePositionStrategy(msg.PositionID, stream.StrategyConfigMsg{
					TargetProfitPct: 30.0,
					StopLossPct:     8.0,
					TrailingStopPct: 5.0,
				}); err != nil {
					log.Printf("override failed: %v", err)
				}
				fmt.Printf("Tighter strategy set for copied position %d\n", msg.PositionID)
			}

		case stream.ExitSignalWithTxServerMessage:
			signed, err := lasersell.SignUnsignedTx(msg.UnsignedTxB64, privateKey)
			if err != nil {
				log.Printf("sign failed: %v", err)
				continue
			}
			sig, err := lasersell.SendTransaction(ctx, nil, lasersell.SendTargetHeliusSender(), signed)
			if err != nil {
				log.Printf("send failed: %v", err)
				continue
			}
			fmt.Printf("Exit: %s\n", sig)

		// Mirror trading events — the stream sends a MirrorBuySignal when a
		// watched wallet buys a token. The client must sign the unsigned tx,
		// submit it, and report the result back via MirrorBuyResult so the
		// stream can track success/failure for auto-disable logic.
		case stream.MirrorBuySignalServerMessage:
			fmt.Printf("Mirror buy signal: wallet=%s mint=%s amount=%d\n",
				msg.WatchedWallet, msg.Mint, msg.AmountQuoteUnits)
			signed, err := lasersell.SignUnsignedTx(msg.UnsignedTxB64, privateKey)
			if err != nil {
				log.Printf("mirror sign failed: %v", err)
				_ = sender.MirrorBuyResult(msg.Mint, false)
				continue
			}
			_, err = lasersell.SendTransaction(ctx, nil, lasersell.SendTargetHeliusSender(), signed)
			if err != nil {
				log.Printf("mirror send failed: %v", err)
				_ = sender.MirrorBuyResult(msg.Mint, false)
				continue
			}
			_ = sender.MirrorBuyResult(msg.Mint, true)
			fmt.Printf("Mirror buy submitted for %s\n", msg.Mint)

		case stream.MirrorBuyFailedServerMessage:
			fmt.Printf("Mirror buy failed: wallet=%s mint=%s reason=%s\n",
				msg.WatchedWallet, msg.Mint, msg.Reason)

		case stream.MirrorWalletAutoDisabledServerMessage:
			fmt.Printf("Mirror wallet auto-disabled: wallet=%s reason=%s losses=%d\n",
				msg.WatchedWallet, msg.Reason, msg.LossCount)
		}
	}
}
