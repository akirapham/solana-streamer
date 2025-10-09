use crate::streaming::event_parser::common::EventMetadata;
use crate::streaming::event_parser::protocols::meteora_dbc::types::PoolConfig;
use crate::{
    impl_unified_event, streaming::event_parser::protocols::meteora_dbc::types::VirtualPool,
};
use borsh::BorshDeserialize;
use serde::{Deserialize, Serialize};
use solana_sdk::pubkey::Pubkey;

// Account event for Meteora DBC Virtual Pool
#[derive(Clone, Debug, Default, PartialEq, Eq, BorshDeserialize)]
pub struct DbcVirtualPoolAccountEvent {
    #[borsh(skip)]
    pub metadata: EventMetadata,
    pub pubkey: Pubkey,
    pub executable: bool,
    pub lamports: u64,
    pub owner: Pubkey,
    pub rent_epoch: u64,
    pub virtual_pool: VirtualPool,
}
impl_unified_event!(DbcVirtualPoolAccountEvent,);

#[derive(Clone, Debug, Default, PartialEq, Eq, BorshDeserialize)]
pub struct DbcPoolConfigAccountEvent {
    #[borsh(skip)]
    pub metadata: EventMetadata,
    pub pubkey: Pubkey,
    pub executable: bool,
    pub lamports: u64,
    pub owner: Pubkey,
    pub rent_epoch: u64,
    pub pool_config: PoolConfig,
}
impl_unified_event!(DbcPoolConfigAccountEvent,);

/// Event discriminator constants
pub mod discriminators {
    // Instruction discriminators

    // Account discriminators
    pub const VIRTUAL_POOL: &[u8] = &[213, 224, 5, 209, 98, 69, 119, 92];
    pub const POOL_CONFIG: &[u8] = &[26, 108, 14, 123, 116, 230, 129, 43];
    pub const CONFIG: &[u8] = &[155, 12, 170, 224, 30, 250, 204, 130];
}
