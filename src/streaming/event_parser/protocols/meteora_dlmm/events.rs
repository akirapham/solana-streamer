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
    pub pubkey: Pubkey,
    pub executable: bool,
    pub lamports: u64,
    pub owner: Pubkey,
    pub rent_epoch: u64,
    pub bin_array: super::types::BinArray,
}

impl_unified_event!(MeteoraDlmmBinArrayAccountEvent,);

/// BinArrayBitmapExtension account state event
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MeteoraDlmmBinArrayBitmapExtensionAccountEvent {
    pub metadata: EventMetadata,
    pub pubkey: Pubkey,
    pub executable: bool,
    pub lamports: u64,
    pub owner: Pubkey,
    pub rent_epoch: u64,
    pub bitmap_extension: super::types::BinArrayBitmapExtension,
}

impl_unified_event!(MeteoraDlmmBinArrayBitmapExtensionAccountEvent,);

pub mod discriminators {
    pub const SWAP: &[u8] = &[81, 108, 227, 190, 205, 208, 10, 196];
    
    // Account discriminators
    pub const LB_PAIR: &[u8] = &[33, 11, 49, 98, 181, 101, 177, 13];
    pub const BIN_ARRAY: &[u8] = &[92, 142, 92, 220, 5, 148, 70, 181];
    pub const BIN_ARRAY_BITMAP_EXTENSION: &[u8] = &[80, 111, 124, 113, 55, 237, 18, 5];
}