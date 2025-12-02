use crate::streaming::event_parser::core::event_parser::GenericEventParseConfig;
use solana_sdk::pubkey::Pubkey;

/// Meteora Damm V2 program id
pub const METEORA_DAMM_V2_PROGRAM_ID: Pubkey =
    solana_sdk::pubkey!("cpamdpZCGKUy5JxQXB4dcpGPiikHawvSWAd6mEn1sGG");

// Configure all event types instruction
pub const CONFIGS: &[GenericEventParseConfig] = &[];
