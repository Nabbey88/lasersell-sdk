export type MarketTypeMsg =
  | "pump_fun"
  | "pump_swap"
  | "meteora_dbc"
  | "meteora_damm_v2"
  | "raydium_launchpad"
  | "raydium_cpmm";

export interface PumpFunContextMsg {}

export interface PumpSwapContextMsg {
  pool: string;
  global_config?: string;
}

export interface MeteoraDbcContextMsg {
  pool: string;
  config: string;
  quote_mint: string;
}

export interface MeteoraDammV2ContextMsg {
  pool: string;
}

export interface RaydiumLaunchpadContextMsg {
  pool: string;
  config: string;
  platform: string;
  quote_mint: string;
  user_quote_account: string;
}

export interface RaydiumCpmmContextMsg {
  pool: string;
  config: string;
  quote_mint: string;
  user_quote_account: string;
}

export interface MarketContextMsg {
  market_type: MarketTypeMsg;
  pumpfun?: PumpFunContextMsg;
  pumpswap?: PumpSwapContextMsg;
  meteora_dbc?: MeteoraDbcContextMsg;
  meteora_damm_v2?: MeteoraDammV2ContextMsg;
  raydium_launchpad?: RaydiumLaunchpadContextMsg;
  raydium_cpmm?: RaydiumCpmmContextMsg;
}

export interface TakeProfitLevelMsg {
  profit_pct: number;
  sell_pct: number;
  trailing_stop_pct: number;
}

export interface StrategyConfigMsg {
  target_profit_pct: number;
  stop_loss_pct: number;
  trailing_stop_pct?: number;
  sell_on_graduation?: boolean;
  take_profit_levels?: TakeProfitLevelMsg[];
  liquidity_guard?: boolean;
  breakeven_trail_pct?: number;
}

export interface AutoBuyConfigMsg {
  wallet_pubkey: string;
  amount_quote_units: number;
  amount_usd1_units?: number;
}

export interface WatchWalletEntryMsg {
  pubkey: string;
  auto_buy?: AutoBuyConfigMsg;
  mirror_sell?: boolean;
}

export interface MirrorConfigMsg {
  max_positions_per_wallet?: number;
  cooldown_sec?: number;
  skip_creator_tokens?: boolean;
  max_active_sol?: number;
  buy_slippage_bps?: number;
  min_liquidity_sol?: number | null;
  max_entry_drift_pct?: number | null;
  max_consecutive_losses?: number | null;
}

export interface LimitsMsg {
  hi_capacity: number;
  pnl_flush_ms: number;
  max_positions_per_session: number;
  max_wallets_per_session: number;
  max_positions_per_wallet: number;
  max_sessions_per_api_key: number;
  max_watch_wallets_per_session: number;
}

export interface PingClientMessage {
  type: "ping";
  client_time_ms: number;
}

export interface ConfigureClientMessage {
  type: "configure";
  wallet_pubkeys: string[];
  strategy: StrategyConfigMsg;
  send_mode?: string;
  tip_lamports?: number;
  watch_wallets?: WatchWalletEntryMsg[];
  mirror_config?: MirrorConfigMsg;
}

export interface UpdateStrategyClientMessage {
  type: "update_strategy";
  strategy: StrategyConfigMsg;
}

export interface ClosePositionClientMessage {
  type: "close_position";
  position_id?: number;
  token_account?: string;
}

export interface RequestExitSignalClientMessage {
  type: "request_exit_signal";
  position_id?: number;
  token_account?: string;
  slippage_bps?: number;
}

export interface UpdateWalletsClientMessage {
  type: "update_wallets";
  wallet_pubkeys: string[];
}

export interface UpdateWatchWalletsClientMessage {
  type: "update_watch_wallets";
  watch_wallets: WatchWalletEntryMsg[];
}

export interface UpdatePositionStrategyClientMessage {
  type: "update_position_strategy";
  position_id: number;
  strategy: StrategyConfigMsg;
}

export interface MirrorBuyResultClientMessage {
  type: "mirror_buy_result";
  mint: string;
  success: boolean;
}

export type ClientMessage =
  | PingClientMessage
  | ConfigureClientMessage
  | UpdateStrategyClientMessage
  | ClosePositionClientMessage
  | RequestExitSignalClientMessage
  | UpdateWalletsClientMessage
  | UpdateWatchWalletsClientMessage
  | UpdatePositionStrategyClientMessage
  | MirrorBuyResultClientMessage;

export interface HelloOkServerMessage {
  type: "hello_ok";
  session_id: number;
  server_time_ms: number;
  limits: LimitsMsg;
}

export interface PongServerMessage {
  type: "pong";
  server_time_ms: number;
}

export interface ErrorServerMessage {
  type: "error";
  code: string;
  message: string;
}

export interface PnlUpdateServerMessage {
  type: "pnl_update";
  position_id: number;
  profit_units: number;
  proceeds_units: number;
  server_time_ms: number;
  token_price_quote?: number;
  market_cap_quote?: number;
  watched: boolean;
}

export interface SlippageBandMsg {
  slippage_bps: number;
  max_tokens: number;
  coverage_pct: number;
}

export interface LiquiditySnapshotServerMessage {
  type: "liquidity_snapshot";
  position_id: number;
  bands: SlippageBandMsg[];
  liquidity_trend: string;
  server_time_ms: number;
  watched: boolean;
}

export interface BalanceUpdateServerMessage {
  type: "balance_update";
  wallet_pubkey: string;
  mint: string;
  token_account?: string;
  token_program?: string;
  tokens: number;
  slot: number;
}

export interface PositionOpenedServerMessage {
  type: "position_opened";
  position_id: number;
  wallet_pubkey: string;
  mint: string;
  token_account: string;
  token_program?: string;
  tokens: number;
  entry_quote_units: number;
  market_context?: MarketContextMsg;
  slot: number;
  token_name?: string;
  token_symbol?: string;
  token_decimals?: number;
  token_price_quote?: number;
  market_cap_quote?: number;
  pool_liquidity_quote?: number;
  opened_at_ms?: number;
  mirror_source?: string;
  watched: boolean;
}

export interface PositionClosedServerMessage {
  type: "position_closed";
  position_id: number;
  wallet_pubkey: string;
  mint: string;
  token_account?: string;
  reason: string;
  slot: number;
  mirror_source?: string;
  watched: boolean;
}

export interface ExitSignalWithTxServerMessage {
  type: "exit_signal_with_tx";
  session_id: number;
  position_id: number;
  wallet_pubkey: string;
  mint: string;
  token_account?: string;
  token_program?: string;
  position_tokens: number;
  profit_units: number;
  reason: string;
  triggered_at_ms: number;
  market_context?: MarketContextMsg;
  unsigned_tx_b64: string;
  sell_tokens?: number;
  level_index?: number;
  mirror_source?: string;
  watched: boolean;
}

export interface TradeTickServerMessage {
  type: "trade_tick";
  position_id: number;
  time_ms: number;
  side: string;
  token_amount: number;
  quote_amount: number;
  price_quote: number;
  maker?: string;
  tx_signature?: string;
  watched: boolean;
}

export interface MirrorBuySignalServerMessage {
  type: "mirror_buy_signal";
  session_id: number;
  watched_wallet: string;
  mint: string;
  user_wallet: string;
  amount_quote_units: number;
  input: string;
  unsigned_tx_b64: string;
  slippage_bps: number;
  send_mode?: string;
  tip_lamports?: number;
  market_context?: MarketContextMsg;
}

export interface MirrorBuyFailedServerMessage {
  type: "mirror_buy_failed";
  watched_wallet: string;
  mint: string;
  reason: string;
}

export interface MirrorWalletAutoDisabledServerMessage {
  type: "mirror_wallet_auto_disabled";
  watched_wallet: string;
  reason: string;
  loss_count: number;
}

export type ServerMessage =
  | HelloOkServerMessage
  | PongServerMessage
  | ErrorServerMessage
  | PnlUpdateServerMessage
  | LiquiditySnapshotServerMessage
  | BalanceUpdateServerMessage
  | PositionOpenedServerMessage
  | PositionClosedServerMessage
  | ExitSignalWithTxServerMessage
  | TradeTickServerMessage
  | MirrorBuySignalServerMessage
  | MirrorBuyFailedServerMessage
  | MirrorWalletAutoDisabledServerMessage;

export function clientMessageFromText(text: string): ClientMessage {
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch (error) {
    throw new Error(`decode client message JSON: ${stringifyError(error)}`);
  }
  return clientMessageFromUnknown(parsed);
}

export function clientMessageFromUnknown(value: unknown): ClientMessage {
  const obj = asRecord(value, "client message");
  const type = asString(obj.type, "client message.type");

  switch (type) {
    case "ping": {
      return {
        type: "ping",
        client_time_ms: asNumber(obj.client_time_ms, "ping.client_time_ms"),
      };
    }
    case "configure": {
      const wallet_pubkeys = parseWalletPubkeys(obj);
      const msg: ConfigureClientMessage = {
        type: "configure",
        wallet_pubkeys,
        strategy: parseStrategyConfig(obj.strategy),
      };
      const send_mode = optionalString(obj.send_mode, "configure.send_mode");
      if (send_mode !== undefined) {
        msg.send_mode = send_mode;
      }
      const tip_lamports = optionalNumber(obj.tip_lamports, "configure.tip_lamports");
      if (tip_lamports !== undefined) {
        msg.tip_lamports = tip_lamports;
      }
      const watch_wallets = optionalWatchWallets(obj.watch_wallets);
      if (watch_wallets !== undefined && watch_wallets.length > 0) {
        msg.watch_wallets = watch_wallets;
      }
      const mirror_config = optionalMirrorConfig(obj.mirror_config);
      if (mirror_config !== undefined) {
        msg.mirror_config = mirror_config;
      }
      return msg;
    }
    case "update_strategy": {
      return {
        type: "update_strategy",
        strategy: parseStrategyConfig(obj.strategy),
      };
    }
    case "close_position": {
      return {
        type: "close_position",
        position_id: optionalNumber(obj.position_id, "close_position.position_id"),
        token_account: optionalString(
          obj.token_account,
          "close_position.token_account",
        ),
      };
    }
    case "sell_now":
    case "request_exit_signal": {
      return {
        type: "request_exit_signal",
        position_id: optionalNumber(
          obj.position_id,
          "request_exit_signal.position_id",
        ),
        token_account: optionalString(
          obj.token_account,
          "request_exit_signal.token_account",
        ),
        slippage_bps: optionalNumber(
          obj.slippage_bps,
          "request_exit_signal.slippage_bps",
        ),
      };
    }
    case "update_wallets": {
      const wallet_pubkeys = parseWalletPubkeys(obj);
      return {
        type: "update_wallets",
        wallet_pubkeys,
      };
    }
    case "update_watch_wallets": {
      const watch_wallets = parseWatchWallets(obj.watch_wallets);
      return {
        type: "update_watch_wallets",
        watch_wallets,
      };
    }
    case "update_position_strategy": {
      return {
        type: "update_position_strategy",
        position_id: asNumber(obj.position_id, "update_position_strategy.position_id"),
        strategy: parseStrategyConfig(obj.strategy),
      };
    }
    case "mirror_buy_result": {
      return {
        type: "mirror_buy_result",
        mint: asString(obj.mint, "mirror_buy_result.mint"),
        success: obj.success === true,
      };
    }
    default:
      throw new Error(`unsupported client message type: ${type}`);
  }
}

export function clientMessageToText(message: ClientMessage): string {
  return JSON.stringify(message);
}

export function serverMessageFromText(text: string): ServerMessage {
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch (error) {
    throw new Error(`decode server message JSON: ${stringifyError(error)}`);
  }
  return serverMessageFromUnknown(parsed);
}

export function serverMessageFromUnknown(value: unknown): ServerMessage {
  const obj = asRecord(value, "server message");
  const type = asString(obj.type, "server message.type");

  switch (type) {
    case "hello_ok": {
      return {
        type: "hello_ok",
        session_id: asNumber(obj.session_id, "hello_ok.session_id"),
        server_time_ms: asNumber(obj.server_time_ms, "hello_ok.server_time_ms"),
        limits: parseLimits(obj.limits),
      };
    }
    case "pong": {
      return {
        type: "pong",
        server_time_ms: asNumber(obj.server_time_ms, "pong.server_time_ms"),
      };
    }
    case "error": {
      return {
        type: "error",
        code: asString(obj.code, "error.code"),
        message: asString(obj.message, "error.message"),
      };
    }
    case "pnl_update": {
      const msg: PnlUpdateServerMessage = {
        type: "pnl_update",
        position_id: asNumber(obj.position_id, "pnl_update.position_id"),
        profit_units: asNumber(obj.profit_units, "pnl_update.profit_units"),
        proceeds_units: asNumber(obj.proceeds_units, "pnl_update.proceeds_units"),
        server_time_ms: asNumber(obj.server_time_ms, "pnl_update.server_time_ms"),
        watched: false,
      };
      const token_price_quote = optionalNumber(obj.token_price_quote, "pnl_update.token_price_quote");
      if (token_price_quote !== undefined) {
        msg.token_price_quote = token_price_quote;
      }
      const market_cap_quote = optionalNumber(obj.market_cap_quote, "pnl_update.market_cap_quote");
      if (market_cap_quote !== undefined) {
        msg.market_cap_quote = market_cap_quote;
      }
      msg.watched = optionalBoolean(obj.watched, "pnl_update.watched") ?? false;
      return msg;
    }
    case "liquidity_snapshot": {
      const rawBands = obj.bands;
      if (!Array.isArray(rawBands)) {
        throw new Error("liquidity_snapshot.bands must be an array");
      }
      const bands: SlippageBandMsg[] = rawBands.map(
        (item: unknown, idx: number) => {
          const band = asRecord(item, `liquidity_snapshot.bands[${idx}]`);
          return {
            slippage_bps: asNumber(band.slippage_bps, `liquidity_snapshot.bands[${idx}].slippage_bps`),
            max_tokens: asNumber(band.max_tokens, `liquidity_snapshot.bands[${idx}].max_tokens`),
            coverage_pct: asNumber(band.coverage_pct, `liquidity_snapshot.bands[${idx}].coverage_pct`),
          };
        },
      );
      return {
        type: "liquidity_snapshot",
        position_id: asNumber(obj.position_id, "liquidity_snapshot.position_id"),
        bands,
        liquidity_trend: asString(obj.liquidity_trend, "liquidity_snapshot.liquidity_trend"),
        server_time_ms: asNumber(obj.server_time_ms, "liquidity_snapshot.server_time_ms"),
        watched: optionalBoolean(obj.watched, "liquidity_snapshot.watched") ?? false,
      };
    }
    case "balance_update": {
      return {
        type: "balance_update",
        wallet_pubkey: asString(obj.wallet_pubkey, "balance_update.wallet_pubkey"),
        mint: asString(obj.mint, "balance_update.mint"),
        token_account: optionalString(
          obj.token_account,
          "balance_update.token_account",
        ),
        token_program: optionalString(
          obj.token_program,
          "balance_update.token_program",
        ),
        tokens: asNumber(obj.tokens, "balance_update.tokens"),
        slot: asNumber(obj.slot, "balance_update.slot"),
      };
    }
    case "position_opened": {
      const msg: PositionOpenedServerMessage = {
        type: "position_opened",
        position_id: asNumber(obj.position_id, "position_opened.position_id"),
        wallet_pubkey: asString(
          obj.wallet_pubkey,
          "position_opened.wallet_pubkey",
        ),
        mint: asString(obj.mint, "position_opened.mint"),
        token_account: asString(obj.token_account, "position_opened.token_account"),
        token_program: optionalString(
          obj.token_program,
          "position_opened.token_program",
        ),
        tokens: asNumber(obj.tokens, "position_opened.tokens"),
        entry_quote_units: asNumber(
          obj.entry_quote_units,
          "position_opened.entry_quote_units",
        ),
        market_context: optionalMarketContext(
          obj.market_context,
          "position_opened.market_context",
        ),
        slot: asNumber(obj.slot, "position_opened.slot"),
        watched: false,
      };
      const token_name = optionalString(obj.token_name, "position_opened.token_name");
      if (token_name !== undefined) {
        msg.token_name = token_name;
      }
      const token_symbol = optionalString(obj.token_symbol, "position_opened.token_symbol");
      if (token_symbol !== undefined) {
        msg.token_symbol = token_symbol;
      }
      const token_decimals = optionalNumber(obj.token_decimals, "position_opened.token_decimals");
      if (token_decimals !== undefined) {
        msg.token_decimals = token_decimals;
      }
      const token_price_quote = optionalNumber(obj.token_price_quote, "position_opened.token_price_quote");
      if (token_price_quote !== undefined) {
        msg.token_price_quote = token_price_quote;
      }
      const market_cap_quote = optionalNumber(obj.market_cap_quote, "position_opened.market_cap_quote");
      if (market_cap_quote !== undefined) {
        msg.market_cap_quote = market_cap_quote;
      }
      const pool_liquidity_quote = optionalNumber(obj.pool_liquidity_quote, "position_opened.pool_liquidity_quote");
      if (pool_liquidity_quote !== undefined) {
        msg.pool_liquidity_quote = pool_liquidity_quote;
      }
      const opened_at_ms = optionalNumber(obj.opened_at_ms, "position_opened.opened_at_ms");
      if (opened_at_ms !== undefined) {
        msg.opened_at_ms = opened_at_ms;
      }
      const mirror_source = optionalString(obj.mirror_source, "position_opened.mirror_source");
      if (mirror_source !== undefined) {
        msg.mirror_source = mirror_source;
      }
      msg.watched = optionalBoolean(obj.watched, "position_opened.watched") ?? false;
      return msg;
    }
    case "position_closed": {
      const msg: PositionClosedServerMessage = {
        type: "position_closed",
        position_id: asNumber(obj.position_id, "position_closed.position_id"),
        wallet_pubkey: asString(
          obj.wallet_pubkey,
          "position_closed.wallet_pubkey",
        ),
        mint: asString(obj.mint, "position_closed.mint"),
        token_account: optionalString(
          obj.token_account,
          "position_closed.token_account",
        ),
        reason: asString(obj.reason, "position_closed.reason"),
        slot: asNumber(obj.slot, "position_closed.slot"),
        watched: false,
      };
      const mirror_source = optionalString(obj.mirror_source, "position_closed.mirror_source");
      if (mirror_source !== undefined) {
        msg.mirror_source = mirror_source;
      }
      msg.watched = optionalBoolean(obj.watched, "position_closed.watched") ?? false;
      return msg;
    }
    case "exit_signal_with_tx": {
      const msg: ExitSignalWithTxServerMessage = {
        type: "exit_signal_with_tx",
        session_id: asNumber(obj.session_id, "exit_signal_with_tx.session_id"),
        position_id: asNumber(obj.position_id, "exit_signal_with_tx.position_id"),
        wallet_pubkey: asString(
          obj.wallet_pubkey,
          "exit_signal_with_tx.wallet_pubkey",
        ),
        mint: asString(obj.mint, "exit_signal_with_tx.mint"),
        token_account: optionalString(
          obj.token_account,
          "exit_signal_with_tx.token_account",
        ),
        token_program: optionalString(
          obj.token_program,
          "exit_signal_with_tx.token_program",
        ),
        position_tokens: asNumber(
          obj.position_tokens,
          "exit_signal_with_tx.position_tokens",
        ),
        profit_units: asNumber(obj.profit_units, "exit_signal_with_tx.profit_units"),
        reason: asString(obj.reason, "exit_signal_with_tx.reason"),
        triggered_at_ms: asNumber(
          obj.triggered_at_ms,
          "exit_signal_with_tx.triggered_at_ms",
        ),
        market_context: optionalMarketContext(
          obj.market_context,
          "exit_signal_with_tx.market_context",
        ),
        unsigned_tx_b64: asString(
          obj.unsigned_tx_b64,
          "exit_signal_with_tx.unsigned_tx_b64",
        ),
        watched: false,
      };
      const sell_tokens = optionalNumber(obj.sell_tokens, "exit_signal_with_tx.sell_tokens");
      if (sell_tokens !== undefined) {
        msg.sell_tokens = sell_tokens;
      }
      const level_index = optionalNumber(obj.level_index, "exit_signal_with_tx.level_index");
      if (level_index !== undefined) {
        msg.level_index = level_index;
      }
      const mirror_source = optionalString(obj.mirror_source, "exit_signal_with_tx.mirror_source");
      if (mirror_source !== undefined) {
        msg.mirror_source = mirror_source;
      }
      msg.watched = optionalBoolean(obj.watched, "exit_signal_with_tx.watched") ?? false;
      return msg;
    }
    case "trade_tick": {
      return {
        type: "trade_tick",
        position_id: asNumber(obj.position_id, "trade_tick.position_id"),
        time_ms: asNumber(obj.time_ms, "trade_tick.time_ms"),
        side: asString(obj.side, "trade_tick.side"),
        token_amount: asNumber(obj.token_amount, "trade_tick.token_amount"),
        quote_amount: asNumber(obj.quote_amount, "trade_tick.quote_amount"),
        price_quote: asNumber(obj.price_quote, "trade_tick.price_quote"),
        maker: optionalString(obj.maker, "trade_tick.maker"),
        tx_signature: optionalString(obj.tx_signature, "trade_tick.tx_signature"),
        watched: optionalBoolean(obj.watched, "trade_tick.watched") ?? false,
      };
    }
    case "mirror_buy_signal": {
      const msg: MirrorBuySignalServerMessage = {
        type: "mirror_buy_signal",
        session_id: asNumber(obj.session_id, "mirror_buy_signal.session_id"),
        watched_wallet: asString(obj.watched_wallet, "mirror_buy_signal.watched_wallet"),
        mint: asString(obj.mint, "mirror_buy_signal.mint"),
        user_wallet: asString(obj.user_wallet, "mirror_buy_signal.user_wallet"),
        amount_quote_units: asNumber(obj.amount_quote_units, "mirror_buy_signal.amount_quote_units"),
        input: asString(obj.input, "mirror_buy_signal.input"),
        unsigned_tx_b64: asString(obj.unsigned_tx_b64, "mirror_buy_signal.unsigned_tx_b64"),
        slippage_bps: asNumber(obj.slippage_bps, "mirror_buy_signal.slippage_bps"),
      };
      const send_mode = optionalString(obj.send_mode, "mirror_buy_signal.send_mode");
      if (send_mode !== undefined) {
        msg.send_mode = send_mode;
      }
      const tip_lamports = optionalNumber(obj.tip_lamports, "mirror_buy_signal.tip_lamports");
      if (tip_lamports !== undefined) {
        msg.tip_lamports = tip_lamports;
      }
      const market_context = optionalMarketContext(obj.market_context, "mirror_buy_signal.market_context");
      if (market_context !== undefined) {
        msg.market_context = market_context;
      }
      return msg;
    }
    case "mirror_buy_failed": {
      return {
        type: "mirror_buy_failed",
        watched_wallet: asString(obj.watched_wallet, "mirror_buy_failed.watched_wallet"),
        mint: asString(obj.mint, "mirror_buy_failed.mint"),
        reason: asString(obj.reason, "mirror_buy_failed.reason"),
      };
    }
    case "mirror_wallet_auto_disabled": {
      return {
        type: "mirror_wallet_auto_disabled",
        watched_wallet: asString(obj.watched_wallet, "mirror_wallet_auto_disabled.watched_wallet"),
        reason: asString(obj.reason, "mirror_wallet_auto_disabled.reason"),
        loss_count: asNumber(obj.loss_count, "mirror_wallet_auto_disabled.loss_count"),
      };
    }
    default:
      throw new Error(`unsupported server message type: ${type}`);
  }
}

export function serverMessageToText(message: ServerMessage): string {
  return JSON.stringify(message);
}

function parseWalletPubkeys(obj: Record<string, unknown>): string[] {
  const legacyWalletPubkey = obj.wallet_pubkey;
  const wallets = obj.wallet_pubkeys ?? legacyWalletPubkey;

  if (typeof wallets === "string") {
    return [wallets];
  }

  if (Array.isArray(wallets)) {
    const parsed = wallets.map((item, idx) =>
      asString(item, `configure.wallet_pubkeys[${idx}]`),
    );
    return parsed;
  }

  throw new Error(
    "configure.wallet_pubkeys must be a string or string[] (legacy wallet_pubkey is supported)",
  );
}

function parseStrategyConfig(value: unknown): StrategyConfigMsg {
  const obj = asRecord(value, "strategy");

  const result: StrategyConfigMsg = {
    target_profit_pct: asNumber(
      obj.target_profit_pct,
      "strategy.target_profit_pct",
    ),
    stop_loss_pct: asNumber(obj.stop_loss_pct, "strategy.stop_loss_pct"),
  };

  const trailing = optionalNumber(
    obj.trailing_stop_pct,
    "strategy.trailing_stop_pct",
  );
  if (trailing !== undefined) {
    result.trailing_stop_pct = trailing;
  }

  const sellOnGraduation = optionalBoolean(
    obj.sell_on_graduation,
    "strategy.sell_on_graduation",
  );
  if (sellOnGraduation !== undefined) {
    result.sell_on_graduation = sellOnGraduation;
  }

  const rawLevels = obj.take_profit_levels;
  if (Array.isArray(rawLevels)) {
    result.take_profit_levels = rawLevels.map(
      (item: unknown, idx: number) => {
        const level = asRecord(item, `strategy.take_profit_levels[${idx}]`);
        return {
          profit_pct: asNumber(level.profit_pct, `strategy.take_profit_levels[${idx}].profit_pct`),
          sell_pct: asNumber(level.sell_pct, `strategy.take_profit_levels[${idx}].sell_pct`),
          trailing_stop_pct: asNumber(level.trailing_stop_pct, `strategy.take_profit_levels[${idx}].trailing_stop_pct`),
        };
      },
    );
  } else {
    result.take_profit_levels = [];
  }

  const liquidityGuard = optionalBoolean(
    obj.liquidity_guard,
    "strategy.liquidity_guard",
  );
  result.liquidity_guard = liquidityGuard ?? false;

  const breakevenTrailPct = optionalNumber(
    obj.breakeven_trail_pct,
    "strategy.breakeven_trail_pct",
  );
  result.breakeven_trail_pct = breakevenTrailPct ?? 0;

  return result;
}

function parseLimits(value: unknown): LimitsMsg {
  const obj = asRecord(value, "limits");

  return {
    hi_capacity: asNumber(obj.hi_capacity, "limits.hi_capacity"),
    pnl_flush_ms: asNumber(obj.pnl_flush_ms, "limits.pnl_flush_ms"),
    max_positions_per_session: asNumber(
      obj.max_positions_per_session,
      "limits.max_positions_per_session",
    ),
    max_wallets_per_session: optionalNumber(
      obj.max_wallets_per_session,
      "limits.max_wallets_per_session",
    ) ?? 0,
    max_positions_per_wallet:
      optionalNumber(
        obj.max_positions_per_wallet,
        "limits.max_positions_per_wallet",
      ) ?? 0,
    max_sessions_per_api_key:
      optionalNumber(
        obj.max_sessions_per_api_key,
        "limits.max_sessions_per_api_key",
      ) ?? 0,
    max_watch_wallets_per_session:
      optionalNumber(
        obj.max_watch_wallets_per_session,
        "limits.max_watch_wallets_per_session",
      ) ?? 0,
  };
}

function optionalMarketContext(
  value: unknown,
  path: string,
): MarketContextMsg | undefined {
  if (value === undefined || value === null) {
    return undefined;
  }

  return parseMarketContext(value, path);
}

function parseMarketContext(value: unknown, path: string): MarketContextMsg {
  const obj = asRecord(value, path);

  return {
    market_type: parseMarketType(obj.market_type, `${path}.market_type`),
    pumpfun: optionalObject(obj.pumpfun, `${path}.pumpfun`),
    pumpswap: optionalObject(obj.pumpswap, `${path}.pumpswap`),
    meteora_dbc: optionalObject(obj.meteora_dbc, `${path}.meteora_dbc`),
    meteora_damm_v2: optionalObject(
      obj.meteora_damm_v2,
      `${path}.meteora_damm_v2`,
    ),
    raydium_launchpad: optionalObject(
      obj.raydium_launchpad,
      `${path}.raydium_launchpad`,
    ),
    raydium_cpmm: optionalObject(obj.raydium_cpmm, `${path}.raydium_cpmm`),
  };
}

function parseMarketType(value: unknown, path: string): MarketTypeMsg {
  const str = asString(value, path);
  switch (str) {
    case "pump_fun":
    case "pump_swap":
    case "meteora_dbc":
    case "meteora_damm_v2":
    case "raydium_launchpad":
    case "raydium_cpmm":
      return str;
    default:
      throw new Error(`invalid market type at ${path}: ${str}`);
  }
}

function parseWatchWallets(value: unknown): WatchWalletEntryMsg[] {
  if (!Array.isArray(value)) {
    throw new Error("watch_wallets must be an array");
  }
  return value.map((item: unknown, idx: number) => {
    const entry = asRecord(item, `watch_wallets[${idx}]`);
    const result: WatchWalletEntryMsg = {
      pubkey: asString(entry.pubkey, `watch_wallets[${idx}].pubkey`),
    };
    if (entry.auto_buy !== undefined && entry.auto_buy !== null) {
      const ab = asRecord(entry.auto_buy, `watch_wallets[${idx}].auto_buy`);
      const autoBuy: AutoBuyConfigMsg = {
        wallet_pubkey: asString(ab.wallet_pubkey, `watch_wallets[${idx}].auto_buy.wallet_pubkey`),
        amount_quote_units: asNumber(ab.amount_quote_units, `watch_wallets[${idx}].auto_buy.amount_quote_units`),
      };
      const usd1 = optionalNumber(ab.amount_usd1_units, `watch_wallets[${idx}].auto_buy.amount_usd1_units`);
      if (usd1 !== undefined) {
        autoBuy.amount_usd1_units = usd1;
      }
      result.auto_buy = autoBuy;
    }
    const mirror_sell = optionalBoolean(entry.mirror_sell, `watch_wallets[${idx}].mirror_sell`);
    if (mirror_sell !== undefined) {
      result.mirror_sell = mirror_sell;
    }
    return result;
  });
}

function optionalWatchWallets(value: unknown): WatchWalletEntryMsg[] | undefined {
  if (value === undefined || value === null) {
    return undefined;
  }
  return parseWatchWallets(value);
}

function optionalMirrorConfig(value: unknown): MirrorConfigMsg | undefined {
  if (value === undefined || value === null) {
    return undefined;
  }
  const obj = asRecord(value, "mirror_config");
  const result: MirrorConfigMsg = {};
  const max_positions_per_wallet = optionalNumber(obj.max_positions_per_wallet, "mirror_config.max_positions_per_wallet");
  if (max_positions_per_wallet !== undefined) {
    result.max_positions_per_wallet = max_positions_per_wallet;
  }
  const cooldown_sec = optionalNumber(obj.cooldown_sec, "mirror_config.cooldown_sec");
  if (cooldown_sec !== undefined) {
    result.cooldown_sec = cooldown_sec;
  }
  const skip_creator_tokens = optionalBoolean(obj.skip_creator_tokens, "mirror_config.skip_creator_tokens");
  if (skip_creator_tokens !== undefined) {
    result.skip_creator_tokens = skip_creator_tokens;
  }
  const max_active_sol = optionalNumber(obj.max_active_sol, "mirror_config.max_active_sol");
  if (max_active_sol !== undefined) {
    result.max_active_sol = max_active_sol;
  }
  const buy_slippage_bps = optionalNumber(obj.buy_slippage_bps, "mirror_config.buy_slippage_bps");
  if (buy_slippage_bps !== undefined) {
    result.buy_slippage_bps = buy_slippage_bps;
  }
  const min_liquidity_sol = optionalNullableNumber(obj.min_liquidity_sol, "mirror_config.min_liquidity_sol");
  if (min_liquidity_sol !== undefined) {
    result.min_liquidity_sol = min_liquidity_sol;
  }
  const max_entry_drift_pct = optionalNullableNumber(obj.max_entry_drift_pct, "mirror_config.max_entry_drift_pct");
  if (max_entry_drift_pct !== undefined) {
    result.max_entry_drift_pct = max_entry_drift_pct;
  }
  const max_consecutive_losses = optionalNullableNumber(obj.max_consecutive_losses, "mirror_config.max_consecutive_losses");
  if (max_consecutive_losses !== undefined) {
    result.max_consecutive_losses = max_consecutive_losses;
  }
  return result;
}

function optionalBoolean(value: unknown, path: string): boolean | undefined {
  if (value === undefined || value === null) {
    return undefined;
  }
  if (typeof value !== "boolean") {
    throw new Error(`${path} must be a boolean`);
  }
  return value;
}

function optionalString(value: unknown, path: string): string | undefined {
  if (value === undefined || value === null) {
    return undefined;
  }
  return asString(value, path);
}

function optionalNumber(value: unknown, path: string): number | undefined {
  if (value === undefined || value === null) {
    return undefined;
  }
  return asNumber(value, path);
}

function optionalNullableNumber(value: unknown, path: string): number | null | undefined {
  if (value === undefined) {
    return undefined;
  }
  if (value === null) {
    return null;
  }
  return asNumber(value, path);
}

function optionalObject<T extends object>(
  value: unknown,
  path: string,
): T | undefined {
  if (value === undefined || value === null) {
    return undefined;
  }
  return asRecord(value, path) as T;
}

function asRecord(value: unknown, path: string): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new Error(`${path} must be an object`);
  }
  return value as Record<string, unknown>;
}

function asString(value: unknown, path: string): string {
  if (typeof value !== "string") {
    throw new Error(`${path} must be a string`);
  }
  return value;
}

function asNumber(value: unknown, path: string): number {
  if (typeof value !== "number" || !Number.isFinite(value)) {
    throw new Error(`${path} must be a finite number`);
  }
  return value;
}

function stringifyError(error: unknown): string {
  if (error instanceof Error) {
    return `${error.name}: ${error.message}`;
  }
  return String(error);
}
