use serde::{Deserialize, Serialize};
use solana_sdk::pubkey::Pubkey;
use borsh::{BorshDeserialize, BorshSerialize};
use crate::streaming::{
    event_parser::{
        common::EventMetadata,
        protocols::meteora_dlmm::{MeteoraDlmmLbPairAccountEvent},
        UnifiedEvent,
    },
    grpc::AccountPretty,
};

/// Bin data from BinArray
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Bin {
    pub amount_x: u64,
    pub amount_y: u64,
    pub liquidity_supply: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, BorshDeserialize, BorshSerialize)]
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
    pub reward_infos: RewardInfo,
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

#[derive(Eq, Copy, Clone, Serialize, Deserialize, Default, Debug, PartialEq, BorshDeserialize, BorshSerialize)]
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

#[derive(Eq, Copy, Clone, Serialize, Deserialize, Default, Debug, PartialEq, BorshDeserialize, BorshSerialize)]
pub struct VariableParameters {
    pub volatility_accumulator: u32,
    pub volatility_reference: u32,
    pub index_reference: i32,
    pub _padding: [u8; 4],
    pub last_update_timestamp: i64,
    pub _padding_1: [u8; 8],
}

#[derive(Eq, Copy, Clone, Serialize, Deserialize, Default, Debug, PartialEq, BorshDeserialize, BorshSerialize)]
pub struct ProtocolFee {
    pub amount_x: u64,
    pub amount_y: u64,
}

#[derive(Eq, Copy, Clone, Serialize, Deserialize, Default, Debug, PartialEq, BorshDeserialize, BorshSerialize)]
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

pub const LBPAIR_SIZE: usize = 712;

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