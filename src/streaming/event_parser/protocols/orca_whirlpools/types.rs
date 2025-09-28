use borsh::BorshDeserialize;
use serde::{Deserialize, Serialize};
use solana_sdk::pubkey::Pubkey;

use crate::streaming::{
    event_parser::{
        common::EventMetadata,
        protocols::orca_whirlpools::{
            WhirlpoolConfigAccountEvent, WhirlpoolPoolStateAccountEvent,
            WhirlpoolTickArrayStateAccountEvent,
        },
        UnifiedEvent,
    },
    grpc::AccountPretty,
};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, BorshDeserialize)]
pub struct WhirlpoolConfig {
    pub fee_authority: Pubkey,
    pub collect_protocol_fees_authority: Pubkey,
    pub reward_emissions_super_authority: Pubkey,

    pub default_protocol_fee_rate: u16,
    pub feature_flags: u16,
}

pub const WHIRLPOOL_CONFIG_SIZE: usize = 100;

pub fn whirlpool_config_decode(data: &[u8]) -> Option<WhirlpoolConfig> {
    if data.len() < WHIRLPOOL_CONFIG_SIZE {
        return None;
    }
    borsh::from_slice::<WhirlpoolConfig>(&data[..WHIRLPOOL_CONFIG_SIZE]).ok()
}

pub fn whirlpool_config_parser(
    account: &AccountPretty,
    metadata: EventMetadata,
) -> Option<Box<dyn UnifiedEvent>> {
    if account.data.len() < WHIRLPOOL_CONFIG_SIZE {
        return None;
    }
    if let Some(whirlpool_config) =
        whirlpool_config_decode(&account.data[8..WHIRLPOOL_CONFIG_SIZE + 8])
    {
        Some(Box::new(WhirlpoolConfigAccountEvent {
            metadata,
            pubkey: account.pubkey,
            executable: account.executable,
            lamports: account.lamports,
            owner: account.owner,
            rent_epoch: account.rent_epoch,
            whirlpool_config: whirlpool_config,
        }))
    } else {
        None
    }
}

pub const NUM_REWARDS: usize = 3;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, BorshDeserialize)]
pub struct WhirlpoolPoolState {
    pub whirlpools_config: Pubkey, // 32
    pub whirlpool_bump: [u8; 1],   // 1

    pub tick_spacing: u16,          // 2
    pub tick_spacing_seed: [u8; 2], // 2

    // Stored as hundredths of a basis point
    // u16::MAX corresponds to ~6.5%
    pub fee_rate: u16, // 2

    // Portion of fee rate taken stored as basis points
    pub protocol_fee_rate: u16, // 2

    // Maximum amount that can be held by Solana account
    pub liquidity: u128, // 16

    // MAX/MIN at Q32.64, but using Q64.64 for rounder bytes
    // Q64.64
    pub sqrt_price: u128,        // 16
    pub tick_current_index: i32, // 4

    pub protocol_fee_owed_a: u64, // 8
    pub protocol_fee_owed_b: u64, // 8

    pub token_mint_a: Pubkey,  // 32
    pub token_vault_a: Pubkey, // 32

    // Q64.64
    pub fee_growth_global_a: u128, // 16

    pub token_mint_b: Pubkey,  // 32
    pub token_vault_b: Pubkey, // 32

    // Q64.64
    pub fee_growth_global_b: u128, // 16

    pub reward_last_updated_timestamp: u64, // 8

    pub reward_infos: [WhirlpoolRewardInfo; NUM_REWARDS], // 384
}

pub const WHIRLPOOL_POOL_STATE_SIZE: usize = 261 + 384;

#[derive(Eq, Copy, Clone, Serialize, Deserialize, Default, Debug, PartialEq, BorshDeserialize)]
pub struct WhirlpoolRewardInfo {
    /// Reward token mint.
    pub mint: Pubkey,
    /// Reward vault token account.
    pub vault: Pubkey,
    /// Authority account that has permission to initialize the reward and set emissions.
    pub authority: Pubkey,
    /// Q64.64 number that indicates how many tokens per second are earned per unit of liquidity.
    pub emissions_per_second_x64: u128,
    /// Q64.64 number that tracks the total tokens earned per unit of liquidity since the reward
    /// emissions were turned on.
    pub growth_global_x64: u128,
}

pub fn whirlpool_pool_state_decode(data: &[u8]) -> Option<WhirlpoolPoolState> {
    if data.len() < WHIRLPOOL_POOL_STATE_SIZE {
        return None;
    }
    borsh::from_slice::<WhirlpoolPoolState>(&data[..WHIRLPOOL_POOL_STATE_SIZE]).ok()
}

pub fn whirlpool_pool_state_parser(
    account: &AccountPretty,
    metadata: EventMetadata,
) -> Option<Box<dyn UnifiedEvent>> {
    if account.data.len() < WHIRLPOOL_POOL_STATE_SIZE {
        return None;
    }
    if let Some(whirlpool_pool_state) =
        whirlpool_pool_state_decode(&account.data[8..WHIRLPOOL_POOL_STATE_SIZE + 8])
    {
        Some(Box::new(WhirlpoolPoolStateAccountEvent {
            metadata,
            pubkey: account.pubkey,
            executable: account.executable,
            lamports: account.lamports,
            owner: account.owner,
            rent_epoch: account.rent_epoch,
            whirlpool_pool_state,
        }))
    } else {
        None
    }
}

pub const TICK_ARRAY_SIZE: usize = 88;

#[derive(Clone, Debug, Default, PartialEq, Eq, BorshDeserialize, Copy)]
pub struct Tick {
    pub initialized: bool,     // 1
    pub liquidity_net: i128,   // 16
    pub liquidity_gross: u128, // 16

    // Q64.64
    pub fee_growth_outside_a: u128, // 16
    // Q64.64
    pub fee_growth_outside_b: u128, // 16

    // Array of Q64.64
    pub reward_growths_outside: [u128; NUM_REWARDS], // 48 = 16 * 3
}

pub const TICK_SIZE: usize = 113;

#[derive(Clone, Debug, PartialEq, Eq, BorshDeserialize)]
pub struct TickArrayState {
    pub start_tick_index: i32,
    pub ticks: [Tick; TICK_ARRAY_SIZE],
    pub whirlpool: Pubkey,
}

impl Default for TickArrayState {
    fn default() -> Self {
        Self {
            start_tick_index: 0,
            ticks: [Tick::default(); TICK_ARRAY_SIZE],
            whirlpool: Pubkey::default(),
        }
    }
}

pub const TICK_ARRAY_STATE_SIZE: usize = 36 + TICK_SIZE * TICK_ARRAY_SIZE;

pub fn tick_array_decode(data: &[u8]) -> Option<TickArrayState> {
    if data.len() < TICK_ARRAY_STATE_SIZE {
        return None;
    }
    borsh::from_slice::<TickArrayState>(&data[..TICK_ARRAY_STATE_SIZE]).ok()
}

pub fn tick_array_parser(
    account: &AccountPretty,
    metadata: EventMetadata,
) -> Option<Box<dyn UnifiedEvent>> {
    if account.data.len() < TICK_ARRAY_STATE_SIZE {
        return None;
    }
    if let Some(tick_array_state) = tick_array_decode(&account.data[8..TICK_ARRAY_STATE_SIZE + 8]) {
        Some(Box::new(WhirlpoolTickArrayStateAccountEvent {
            metadata,
            pubkey: account.pubkey,
            executable: account.executable,
            lamports: account.lamports,
            owner: account.owner,
            rent_epoch: account.rent_epoch,
            tick_array_state,
        }))
    } else {
        log::info!("Failed to decode tick array account: {}", account.pubkey);
        None
    }
}

#[derive(BorshDeserialize, Clone, PartialEq, Eq, Serialize, Deserialize, Debug)]
pub enum AccountsType {
    TransferHookA,
    TransferHookB,
    TransferHookReward,
    TransferHookInput,
    TransferHookIntermediate,
    TransferHookOutput,
    SupplementalTickArrays,
    SupplementalTickArraysOne,
    SupplementalTickArraysTwo,
}

#[derive(BorshDeserialize, Clone, Serialize, Deserialize, PartialEq, Eq, Debug)]
pub struct RemainingAccountsSlice {
    pub accounts_type: AccountsType,
    pub length: u8,
}

#[derive(BorshDeserialize, Clone, PartialEq, Eq, Serialize, Deserialize, Debug)]
pub struct RemainingAccountsInfo {
    pub slices: Vec<RemainingAccountsSlice>,
}

#[derive(Serialize, Deserialize, BorshDeserialize, Clone, Default, Copy, Debug, PartialEq, Eq)]
pub struct WhirlpoolBumps {
    pub whirlpool_bump: u8,
}

#[derive(Serialize, Deserialize, BorshDeserialize, Clone, Default, Copy)]
pub struct OpenPositionBumps {
    pub position_bump: u8,
}

#[derive(Serialize, Deserialize, BorshDeserialize, Clone, Default, Copy)]
pub struct OpenPositionWithMetadataBumps {
    pub position_bump: u8,
    pub metadata_bump: u8,
}
