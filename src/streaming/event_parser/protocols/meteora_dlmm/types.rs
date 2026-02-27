use crate::streaming::{
    event_parser::{
        common::EventMetadata,
        protocols::meteora_dlmm::{
            MeteoraDlmmBinArrayAccountEvent, MeteoraDlmmBinArrayBitmapExtensionAccountEvent,
            MeteoraDlmmLbPairAccountEvent,
        },
        UnifiedEvent,
    },
    grpc::AccountPretty,
};
use borsh::{BorshDeserialize, BorshSerialize};
use serde::{Deserialize, Serialize};
use solana_sdk::pubkey::Pubkey;

#[derive(
    Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, BorshDeserialize, BorshSerialize,
)]
pub struct LbPair {
    pub parameters: StaticParameters,
    pub v_parameters: VariableParameters,
    pub bump_seed: [u8; 1],
    pub bin_step_seed: [u8; 2],
    pub pair_type: u8,
    pub active_id: i32,
    pub bin_step: u16,
    pub status: u8,
    pub require_base_factor_seed: u8,
    pub base_factor_seed: [u8; 2],
    pub activation_type: u8,
    pub creator_pool_on_off_control: u8,
    pub token_x_mint: Pubkey,
    pub token_y_mint: Pubkey,
    pub reserve_x: Pubkey,
    pub reserve_y: Pubkey,
    pub protocol_fee: ProtocolFee,
    pub _padding_1: [u8; 32],
    pub reward_infos: [RewardInfo; 2],
    pub oracle: Pubkey,
    pub bin_array_bitmap: [u64; 16],
    pub last_updated_at: i64,
    pub _padding_2: [u8; 32],
    pub pre_activation_swap_address: Pubkey,
    pub base_key: Pubkey,
    pub activation_point: u64,
    pub pre_activation_duration: u64,
    pub _padding_3: [u8; 8],
    pub _padding_4: u64,
    pub creator: Pubkey,
    pub token_mint_x_program_flag: u8,
    pub token_mint_y_program_flag: u8,
    pub _reserved: [u8; 22],
}

#[derive(
    Eq,
    Copy,
    Clone,
    Serialize,
    Deserialize,
    Default,
    Debug,
    PartialEq,
    BorshDeserialize,
    BorshSerialize,
)]
pub struct StaticParameters {
    pub base_factor: u16,
    pub filter_period: u16,
    pub decay_period: u16,
    pub reduction_factor: u16,
    pub variable_fee_control: u32,
    pub max_volatility_accumulator: u32,
    pub min_bin_id: i32,
    pub max_bin_id: i32,
    pub protocol_share: u16,
    pub base_fee_power_factor: u8,
    pub _padding: [u8; 5],
}

#[derive(
    Eq,
    Copy,
    Clone,
    Serialize,
    Deserialize,
    Default,
    Debug,
    PartialEq,
    BorshDeserialize,
    BorshSerialize,
)]
pub struct VariableParameters {
    pub volatility_accumulator: u32,
    pub volatility_reference: u32,
    pub index_reference: i32,
    pub _padding: [u8; 4],
    pub last_update_timestamp: i64,
    pub _padding_1: [u8; 8],
}

#[derive(
    Eq,
    Copy,
    Clone,
    Serialize,
    Deserialize,
    Default,
    Debug,
    PartialEq,
    BorshDeserialize,
    BorshSerialize,
)]
pub struct ProtocolFee {
    pub amount_x: u64,
    pub amount_y: u64,
}

#[derive(
    Eq,
    Copy,
    Clone,
    Serialize,
    Deserialize,
    Default,
    Debug,
    PartialEq,
    BorshDeserialize,
    BorshSerialize,
)]
pub struct RewardInfo {
    pub mint: Pubkey,
    pub vault: Pubkey,
    pub funder: Pubkey,
    pub reward_duration: u64,
    pub reward_duration_end: u64,
    pub reward_rate: u128,
    pub last_update_time: u64,
    pub cumulative_seconds_with_empty_liquidity_reward: u64,
}

pub const LBPAIR_SIZE: usize = 752 + 144;

pub fn lbpair_decode(data: &[u8]) -> Option<LbPair> {
    if data.len() < LBPAIR_SIZE {
        return None;
    }
    borsh::from_slice::<LbPair>(&data[..LBPAIR_SIZE]).ok()
}

pub fn lbpair_parser(
    account: &AccountPretty,
    metadata: EventMetadata,
) -> Option<Box<dyn UnifiedEvent>> {
    if account.data.len() < LBPAIR_SIZE + 8 {
        return None;
    }
    if let Some(lbpair) = lbpair_decode(&account.data[8..LBPAIR_SIZE + 8]) {
        Some(Box::new(MeteoraDlmmLbPairAccountEvent {
            metadata,
            pubkey: account.pubkey,
            executable: account.executable,
            lamports: account.lamports,
            owner: account.owner,
            rent_epoch: account.rent_epoch,
            lbpair,
        }))
    } else {
        None
    }
}

/// Bin data structure - represents liquidity at a specific price point
#[derive(Debug, Clone, Copy, Serialize, Deserialize, Default, BorshDeserialize, BorshSerialize)]
pub struct Bin {
    pub amount_x: u64,
    pub amount_y: u64,
    pub price: u128,
    pub liquidity_supply: u128,
    pub reward_per_token_stored: [u128; 2],
    pub fee_amount_x_per_token_stored: u128,
    pub fee_amount_y_per_token_stored: u128,
    pub amount_x_in: u128,
    pub amount_y_in: u128,
}

/// BinArray - collection of 70 consecutive bins
#[derive(Debug, Clone, Serialize, Deserialize, BorshDeserialize, BorshSerialize)]
pub struct BinArray {
    pub index: i64,
    pub version: u8,
    pub _padding: [u8; 7],
    pub lb_pair: Pubkey,
    #[serde(with = "serde_big_array::BigArray")]
    pub bins: [Bin; 70],
}

impl Default for BinArray {
    fn default() -> Self {
        Self {
            index: 0,
            version: 0,
            _padding: [0; 7],
            lb_pair: Pubkey::default(),
            bins: [Bin::default(); 70],
        }
    }
}

pub const BIN_ARRAY_SIZE: usize = 10128;

pub fn binarray_decode(data: &[u8]) -> Option<BinArray> {
    if data.len() < BIN_ARRAY_SIZE {
        return None;
    }
    borsh::from_slice::<BinArray>(&data[..BIN_ARRAY_SIZE]).ok()
}

pub fn binarray_parser(
    account: &AccountPretty,
    metadata: EventMetadata,
) -> Option<Box<dyn UnifiedEvent>> {
    if account.data.len() < BIN_ARRAY_SIZE + 8 {
        return None;
    }
    if let Some(bin_array) = binarray_decode(&account.data[8..BIN_ARRAY_SIZE + 8]) {
        Some(Box::new(MeteoraDlmmBinArrayAccountEvent {
            metadata,
            pubkey: account.pubkey,
            executable: account.executable,
            lamports: account.lamports,
            owner: account.owner,
            rent_epoch: account.rent_epoch,
            bin_array,
        }))
    } else {
        None
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, BorshDeserialize, BorshSerialize)]
pub struct BinArrayBitmapExtension {
    pub lb_pair: Pubkey,
    pub positive_bin_array_bitmap: [[u64; 8]; 12],
    pub negative_bin_array_bitmap: [[u64; 8]; 12],
}

pub const BIN_ARRAY_BITMAP_EXTENSION_SIZE: usize = 1560;

pub fn bitmap_extension_decode(data: &[u8]) -> Option<BinArrayBitmapExtension> {
    if data.len() < BIN_ARRAY_BITMAP_EXTENSION_SIZE {
        return None;
    }
    borsh::from_slice::<BinArrayBitmapExtension>(&data[..BIN_ARRAY_BITMAP_EXTENSION_SIZE]).ok()
}

pub fn bitmap_extension_parser(
    account: &AccountPretty,
    metadata: EventMetadata,
) -> Option<Box<dyn UnifiedEvent>> {
    if account.data.len() < BIN_ARRAY_BITMAP_EXTENSION_SIZE + 8 {
        return None;
    }
    if let Some(bitmap_extension) = bitmap_extension_decode(&account.data[8..]) {
        Some(Box::new(MeteoraDlmmBinArrayBitmapExtensionAccountEvent {
            metadata,
            pubkey: account.pubkey,
            executable: account.executable,
            lamports: account.lamports,
            owner: account.owner,
            rent_epoch: account.rent_epoch,
            bitmap_extension,
        }))
    } else {
        None
    }
}
