use crate::impl_unified_event;
use crate::streaming::event_parser::common::EventMetadata;
use crate::streaming::event_parser::protocols::meteora_dlmm::types::LbPair;
use borsh::BorshDeserialize;
use serde::{Deserialize, Serialize};
use solana_sdk::pubkey::Pubkey;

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

/// Swap transaction event  
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, BorshDeserialize)]
pub struct MeteoraDlmmSwapEvent {
    #[borsh(skip)]
    pub metadata: EventMetadata,
    pub amount_in: u64,
    pub min_amount_out: u64,

    pub lb_pair: Pubkey,
    pub reserve_x: Pubkey,
    pub reserve_y: Pubkey,
    pub user_token_in: Pubkey,
    pub user_token_out: Pubkey,
    pub token_x_mint: Pubkey,
    pub token_y_mint: Pubkey,
    pub oracle: Pubkey,
    pub user: Pubkey,
    pub token_x_program: Pubkey,
    pub token_y_program: Pubkey,
}

impl_unified_event!(MeteoraDlmmSwapEvent,);

pub mod discriminators {
    pub const SWAP: &[u8] = &[248, 198, 158, 145, 225, 117, 135, 200];
    pub const SWAP2: &[u8] = &[65, 75, 63, 76, 235, 91, 91, 136];

    // Account discriminators
    pub const LB_PAIR: &[u8] = &[33, 11, 49, 98, 181, 101, 177, 13];
    pub const BIN_ARRAY: &[u8] = &[92, 142, 92, 220, 5, 148, 70, 181];
    pub const BIN_ARRAY_BITMAP_EXTENSION: &[u8] = &[80, 111, 124, 113, 55, 237, 18, 5];
}
