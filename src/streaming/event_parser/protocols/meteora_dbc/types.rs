use borsh::BorshDeserialize;
use serde::{Deserialize, Serialize};
use solana_sdk::pubkey::Pubkey;

use crate::streaming::{
    event_parser::{
        common::EventMetadata,
        protocols::meteora_dbc::{DbcPoolConfigAccountEvent, DbcVirtualPoolAccountEvent},
        UnifiedEvent,
    },
    grpc::AccountPretty,
};

#[derive(Debug, Default, BorshDeserialize, Serialize, Deserialize, PartialEq, Eq, Clone)]
pub struct PoolMetrics {
    pub total_protocol_base_fee: u64,
    pub total_protocol_quote_fee: u64,
    pub total_trading_base_fee: u64,
    pub total_trading_quote_fee: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, BorshDeserialize, Serialize, Deserialize, Default)]
pub struct VirtualPool {
    /// volatility tracker
    pub volatility_tracker: VolatilityTracker,
    /// config key
    pub config: Pubkey,
    /// creator
    pub creator: Pubkey,
    /// base mint
    pub base_mint: Pubkey,
    /// base vault
    pub base_vault: Pubkey,
    /// quote vault
    pub quote_vault: Pubkey,
    /// base reserve
    pub base_reserve: u64,
    /// quote reserve
    pub quote_reserve: u64,
    /// protocol base fee
    pub protocol_base_fee: u64,
    /// protocol quote fee
    pub protocol_quote_fee: u64,
    /// partner base fee
    pub partner_base_fee: u64,
    /// trading quote fee
    pub partner_quote_fee: u64,
    /// current price
    pub sqrt_price: u128,
    /// Activation point
    pub activation_point: u64,
    /// pool type, spl token or token2022
    pub pool_type: u8,
    /// is migrated
    pub is_migrated: u8,
    /// is partner withdraw surplus
    pub is_partner_withdraw_surplus: u8,
    /// is protocol withdraw surplus
    pub is_protocol_withdraw_surplus: u8,
    /// migration progress
    pub migration_progress: u8,
    /// is withdraw leftover
    pub is_withdraw_leftover: u8,
    /// is creator withdraw surplus
    pub is_creator_withdraw_surplus: u8,
    /// migration fee withdraw status, first bit is for partner, second bit is for creator
    pub migration_fee_withdraw_status: u8,
    /// pool metrics
    pub metrics: PoolMetrics,
    /// The time curve is finished
    pub finish_curve_timestamp: u64,
    /// creator base fee
    pub creator_base_fee: u64,
    /// creator quote fee
    pub creator_quote_fee: u64,
    /// Padding for further use
    pub _padding_1: [u64; 7],
}

#[derive(Debug, Default, BorshDeserialize, Serialize, Deserialize, PartialEq, Eq, Clone)]
pub struct VolatilityTracker {
    pub last_update_timestamp: u64,
    pub padding: [u8; 8],           // Add padding for u128 alignment
    pub sqrt_price_reference: u128, // reference sqrt price
    pub volatility_accumulator: u128,
    pub volatility_reference: u128, // decayed volatility accumulator
}

pub const VIRTUAL_POOL_SIZE: usize = 416;
pub const POOL_METRICS_SIZE: usize = 32;
pub const VOLATILITY_TRACKER_SIZE: usize = 64;

pub fn virtual_pool_decode(data: &[u8]) -> Option<VirtualPool> {
    if data.len() < VIRTUAL_POOL_SIZE {
        return None;
    }
    borsh::from_slice::<VirtualPool>(&data[..VIRTUAL_POOL_SIZE]).ok()
}

pub fn virtual_pool_parser(
    account: &AccountPretty,
    metadata: EventMetadata,
) -> Option<Box<dyn UnifiedEvent>> {
    if account.data.len() < VIRTUAL_POOL_SIZE {
        return None;
    }
    if let Some(virtual_pool) = virtual_pool_decode(&account.data[8..VIRTUAL_POOL_SIZE + 8]) {
        Some(Box::new(DbcVirtualPoolAccountEvent {
            metadata,
            pubkey: account.pubkey,
            executable: account.executable,
            lamports: account.lamports,
            owner: account.owner,
            rent_epoch: account.rent_epoch,
            virtual_pool,
        }))
    } else {
        log::info!("Failed to decode Meteora DBC Virtual Pool account: {}", account.pubkey);
        None
    }
}

pub const MAX_CURVE_POINT_CONFIG: usize = 20;

#[derive(Clone, Debug, PartialEq, Eq, BorshDeserialize, Serialize, Deserialize, Default)]
pub struct PoolConfig {
    /// quote mint
    pub quote_mint: Pubkey,
    /// Address to get the fee
    pub fee_claimer: Pubkey,
    /// Address to receive extra base token after migration, in case token is fixed supply
    pub leftover_receiver: Pubkey,
    /// Pool fee
    pub pool_fees: PoolFeesConfig,
    /// Collect fee mode
    pub collect_fee_mode: u8,
    /// migration option
    pub migration_option: u8,
    /// whether mode slot or timestamp
    pub activation_type: u8,
    /// token decimals
    pub token_decimal: u8,
    /// version
    pub version: u8,
    /// token type of base token
    pub token_type: u8,
    /// quote token flag
    pub quote_token_flag: u8,
    /// partner locked lp percentage
    pub partner_locked_lp_percentage: u8,
    /// partner lp percentage
    pub partner_lp_percentage: u8,
    /// creator post migration fee percentage
    pub creator_locked_lp_percentage: u8,
    /// creator lp percentage
    pub creator_lp_percentage: u8,
    /// migration fee option
    pub migration_fee_option: u8,
    /// flag to indicate whether token is dynamic supply (0) or fixed supply (1)
    pub fixed_token_supply_flag: u8,
    /// creator trading fee percentage
    pub creator_trading_fee_percentage: u8,
    /// token update authority
    pub token_update_authority: u8,
    /// migration fee percentage
    pub migration_fee_percentage: u8,
    /// creator migration fee percentage
    pub creator_migration_fee_percentage: u8,
    /// padding 0
    pub _padding_0: [u8; 7],
    /// swap base amount
    pub swap_base_amount: u64,
    /// migration quote threshold (in quote token)
    pub migration_quote_threshold: u64,
    /// migration base threshold (in base token)
    pub migration_base_threshold: u64,
    /// migration sqrt price
    pub migration_sqrt_price: u128,
    /// locked vesting config
    pub locked_vesting_config: LockedVestingConfig,
    /// pre migration token supply
    pub pre_migration_token_supply: u64,
    /// post migration token supply
    pub post_migration_token_supply: u64,
    /// migrated pool collect fee mode
    pub migrated_collect_fee_mode: u8,
    /// migrated dynamic fee option.
    pub migrated_dynamic_fee: u8,
    /// migrated pool fee in bps
    pub migrated_pool_fee_bps: u16,
    /// padding 1
    pub _padding_1: [u8; 12],
    /// padding 2
    pub _padding_2: u128,
    /// minimum price
    pub sqrt_start_price: u128,
    /// curve, only use 20 point firstly, we can extend that latter
    // each distribution will include curve[i].sqrt_price + curve[i+1].sqrt_price + curve[i+1].liquidity
    // for the first: sqrt_start_price + curve[0].sqrt_price + curve[0].liquidity
    pub curve: [LiquidityDistributionConfig; MAX_CURVE_POINT_CONFIG],
}

pub const POOL_CONFIG_SIZE: usize = 1040;

#[derive(Debug, Default, BorshDeserialize, Serialize, Deserialize, PartialEq, Eq, Clone)]
pub struct BaseFeeConfig {
    pub cliff_fee_numerator: u64,
    // reverse order to ensure it is backward-compatible on fee scheduler
    // first_factor: number_of_period, period_frequency: second_factor, reduction_factor: third_factor
    pub second_factor: u64,
    pub third_factor: u64,
    pub first_factor: u16,
    pub base_fee_mode: u8,
    pub padding_0: [u8; 5],
}

#[derive(Debug, Default, BorshDeserialize, Serialize, Deserialize, PartialEq, Eq, Clone)]
pub struct DynamicFeeConfig {
    pub initialized: u8, // 0, ignore for dynamic fee
    pub padding: [u8; 7],
    pub max_volatility_accumulator: u32,
    pub variable_fee_control: u32,
    pub bin_step: u16,
    pub filter_period: u16,
    pub decay_period: u16,
    pub reduction_factor: u16,
    pub padding2: [u8; 8], // Add padding for u128 alignment
    pub bin_step_u128: u128,
}

#[derive(Debug, Default, BorshDeserialize, Serialize, Deserialize, PartialEq, Eq, Clone)]
pub struct PoolFeesConfig {
    pub base_fee: BaseFeeConfig,
    pub dynamic_fee: DynamicFeeConfig,
    pub padding_0: [u64; 5],
    pub padding_1: [u8; 6],
    pub protocol_fee_percent: u8,
    pub referral_fee_percent: u8,
}

pub const POOL_FEES_CONFIG_SIZE: usize = 128;

#[derive(Debug, Default, BorshDeserialize, Serialize, Deserialize, PartialEq, Eq, Clone)]
pub struct LockedVestingConfig {
    pub amount_per_period: u64,
    pub cliff_duration_from_migration_time: u64,
    pub frequency: u64,
    pub number_of_period: u64,
    pub cliff_unlock_amount: u64,
    pub _padding: u64,
}
pub const LOCKED_VESTING_CONFIG_SIZE: usize = 48;

#[derive(Debug, Default, BorshDeserialize, Serialize, Deserialize, PartialEq, Eq, Clone)]
pub struct LiquidityDistributionConfig {
    pub sqrt_price: u128,
    pub liquidity: u128,
}

pub fn pool_config_decode(data: &[u8]) -> Option<PoolConfig> {
    if data.len() < POOL_CONFIG_SIZE {
        return None;
    }
    borsh::from_slice::<PoolConfig>(&data[..POOL_CONFIG_SIZE]).ok()
}

pub fn pool_config_parser(
    account: &AccountPretty,
    metadata: EventMetadata,
) -> Option<Box<dyn UnifiedEvent>> {
    if account.data.len() < VIRTUAL_POOL_SIZE {
        return None;
    }
    if let Some(pool_config) = pool_config_decode(&account.data[8..POOL_CONFIG_SIZE + 8]) {
        Some(Box::new(DbcPoolConfigAccountEvent {
            metadata,
            pubkey: account.pubkey,
            executable: account.executable,
            lamports: account.lamports,
            owner: account.owner,
            rent_epoch: account.rent_epoch,
            pool_config,
        }))
    } else {
        log::info!("Failed to decode Meteora DBC Pool Config account: {}", account.pubkey);
        None
    }
}
