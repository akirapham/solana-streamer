use crate::streaming::event_parser::common::EventMetadata;
use crate::impl_unified_event;
use serde::{Deserialize, Serialize};
use solana_sdk::pubkey::Pubkey;
use crate::streaming::event_parser::protocols::meteora_dlmm::types::LbPair;

/// LbPair account state event
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MeteoraDlmmLbPairAccountEvent {
    pub metadata: EventMetadata,
    pub pubkey: Pubkey,
    pub executable: bool,
    pub lamports: u64,
    pub owner: Pubkey,
    pub rent_epoch: u64,
    pub lbpair: LbPair,
}

impl_unified_event!(MeteoraDlmmLbPairAccountEvent,);

/// BinArray account state event
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MeteoraDlmmBinArrayAccountEvent {
    pub metadata: EventMetadata,
    pub lb_pair: Pubkey,
    pub bins: Vec<super::types::Bin>,
}

impl_unified_event!(MeteoraDlmmBinArrayAccountEvent,);

pub mod discriminators {
    // Swap2 instruction discriminator: sha256("global:swap2")[:8]
    pub const SWAP2: &[u8] = &[0x9c, 0x8a, 0xaa, 0xea, 0xd9, 0xfa, 0x02, 0x62];
    
    // Account discriminators
    pub const LB_PAIR: &[u8] = &[0x7e, 0x9f, 0x8c, 0x3b, 0x77, 0x4a, 0x3b, 0x0a];
    pub const BIN_ARRAY: &[u8] = &[0x3e, 0x5e, 0x4a, 0x5f, 0x9c, 0xf6, 0x2e, 0x8f];
}