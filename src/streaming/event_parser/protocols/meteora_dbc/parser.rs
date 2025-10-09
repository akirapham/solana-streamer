use crate::streaming::event_parser::{
    common::{
        read_u128_le, read_u16_le, read_u64_le, read_u8_le, EventMetadata, EventType, ProtocolType,
    },
    core::event_parser::GenericEventParseConfig,
    UnifiedEvent,
};
use borsh::BorshDeserialize;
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
