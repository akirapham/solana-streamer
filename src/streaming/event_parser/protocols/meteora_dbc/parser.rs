use crate::streaming::event_parser::core::event_parser::GenericEventParseConfig;
use solana_sdk::pubkey::Pubkey;

/// DBC program id
pub const DBC_PROGRAM_ID: Pubkey =
    solana_sdk::pubkey!("dbcij3LWUppWqq96dh6gJWwBifmcGfLSB5D4DuSMaqN");

// instruction list
/*
initialize_virtual_pool_with_spl_token
initialize_virtual_pool_with_token2022
migrate_meteora_damm
migration_damm_v2
swap
swap2
transfer_pool_creator
*/

// Configure all event types instruction
pub const CONFIGS: &[GenericEventParseConfig] = &[];
