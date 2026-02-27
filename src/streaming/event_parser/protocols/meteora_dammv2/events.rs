use crate::impl_unified_event;
use crate::streaming::event_parser::common::EventMetadata;
use crate::streaming::event_parser::protocols::meteora_dammv2::types::Pool;
use borsh::BorshDeserialize;
use solana_sdk::pubkey::Pubkey;

// Account event for Meteora DAMM V2 Pool
#[derive(Clone, Debug, Default, PartialEq, Eq, BorshDeserialize)]
pub struct MeteoraDammV2PoolAccountEvent {
    #[borsh(skip)]
    pub metadata: EventMetadata,
    pub pubkey: Pubkey,
    pub executable: bool,
    pub lamports: u64,
    pub owner: Pubkey,
    pub rent_epoch: u64,
    pub pool: Pool,
}
impl_unified_event!(MeteoraDammV2PoolAccountEvent,);

/// Event discriminator constants
pub mod discriminators {
    pub const POOL: &[u8] = &[241, 154, 109, 4, 17, 177, 109, 188];
}
