use crate::streaming::event_parser::core::event_parser::GenericEventParseConfig;
use solana_sdk::pubkey::Pubkey;

/// Meteora DLMM program ID
pub const METEORA_DLMM_PROGRAM_ID: Pubkey =
    solana_sdk::pubkey!("LBUZKhRxPF3XUpBCjp4YzTKgLccjZhTSDM9YuVaPwxo");

// No instruction parsers - we'll rely on account state updates only
pub const CONFIGS: &[GenericEventParseConfig] = &[];
