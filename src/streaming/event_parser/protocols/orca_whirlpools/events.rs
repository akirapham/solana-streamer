use crate::impl_unified_event;
use crate::streaming::event_parser::common::EventMetadata;
use crate::streaming::event_parser::protocols::orca_whirlpools::types::{
    OracleState, RemainingAccountsInfo, TickArrayState, WhirlpoolBumps, WhirlpoolConfig,
    WhirlpoolPoolState,
};
use borsh::BorshDeserialize;
use serde::{Deserialize, Serialize};
use solana_sdk::pubkey::Pubkey;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WhirlpoolInitializePoolEvent {
    pub metadata: EventMetadata,
    pub bumps: WhirlpoolBumps,
    pub tick_spacing: u16,
    pub initial_sqrt_price: u128,
    pub whirlpools_config: Pubkey,
    pub token_mint_a: Pubkey,
    pub token_mint_b: Pubkey,
    pub funder: Pubkey,
    pub whirlpool: Pubkey,
    pub token_vault_a: Pubkey,
    pub token_vault_b: Pubkey,
    pub fee_tier: Pubkey,
    pub token_program: Pubkey,
    pub system_program: Pubkey,
    pub rent: Pubkey,
}

impl_unified_event!(WhirlpoolInitializePoolEvent,);

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WhirlpoolInitializePoolV2Event {
    pub metadata: EventMetadata,
    pub tick_spacing: u16,
    pub initial_sqrt_price: u128,
    pub whirlpools_config: Pubkey,
    pub token_mint_a: Pubkey,
    pub token_mint_b: Pubkey,
    pub token_badge_a: Pubkey,
    pub token_badge_b: Pubkey,
    pub funder: Pubkey,
    pub whirlpool: Pubkey,
    pub token_vault_a: Pubkey,
    pub token_vault_b: Pubkey,
    pub fee_tier: Pubkey,
    pub token_program_a: Pubkey,
    pub token_program_b: Pubkey,
    pub system_program: Pubkey,
    pub rent: Pubkey,
}

impl_unified_event!(WhirlpoolInitializePoolV2Event,);

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct WhirlpoolIncreaseLiquidityEvent {
    pub metadata: EventMetadata,
    pub liquidity_amount: u128,
    pub token_max_a: u64,
    pub token_max_b: u64,
    pub whirlpool: Pubkey,
    pub token_program: Pubkey,
    pub position_authority: Pubkey,
    pub position: Pubkey,
    pub position_token_account: Pubkey,
    pub token_owner_account_a: Pubkey,
    pub token_owner_account_b: Pubkey,
    pub token_vault_a: Pubkey,
    pub token_vault_b: Pubkey,
    pub tick_array_lower: Pubkey,
    pub tick_array_upper: Pubkey,
}

impl_unified_event!(WhirlpoolIncreaseLiquidityEvent,);

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct WhirlpoolDecreaseLiquidityEvent {
    pub metadata: EventMetadata,
    pub liquidity_amount: u128,
    pub token_min_a: u64,
    pub token_min_b: u64,
    pub whirlpool: Pubkey,
    pub token_program: Pubkey,
    pub position_authority: Pubkey,
    pub position: Pubkey,
    pub position_token_account: Pubkey,
    pub token_owner_account_a: Pubkey,
    pub token_owner_account_b: Pubkey,
    pub token_vault_a: Pubkey,
    pub token_vault_b: Pubkey,
    pub tick_array_lower: Pubkey,
    pub tick_array_upper: Pubkey,
}

impl_unified_event!(WhirlpoolDecreaseLiquidityEvent,);

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct WhirlpoolDecreaseLiquidityV2Event {
    pub metadata: EventMetadata,
    pub liquidity_amount: u128,
    pub token_min_a: u64,
    pub token_min_b: u64,
    pub remaining_accounts_info: Option<RemainingAccountsInfo>,
    pub whirlpool: Pubkey,
    pub token_program_a: Pubkey,
    pub token_program_b: Pubkey,
    pub memo_program: Pubkey,
    pub position_authority: Pubkey,
    pub position: Pubkey,
    pub position_token_account: Pubkey,
    pub token_mint_a: Pubkey,
    pub token_mint_b: Pubkey,
    pub token_owner_account_a: Pubkey,
    pub token_owner_account_b: Pubkey,
    pub token_vault_a: Pubkey,
    pub token_vault_b: Pubkey,
    pub tick_array_lower: Pubkey,
    pub tick_array_upper: Pubkey,
    pub remaining_accounts: Vec<Pubkey>,
}

impl_unified_event!(WhirlpoolDecreaseLiquidityV2Event,);

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct WhirlpoolIncreaseLiquidityV2Event {
    pub metadata: EventMetadata,
    pub liquidity_amount: u128,
    pub token_max_a: u64,
    pub token_max_b: u64,
    pub remaining_accounts_info: Option<RemainingAccountsInfo>,
    pub whirlpool: Pubkey,
    pub token_program_a: Pubkey,
    pub token_program_b: Pubkey,
    pub memo_program: Pubkey,
    pub position_authority: Pubkey,
    pub position: Pubkey,
    pub position_token_account: Pubkey,
    pub token_mint_a: Pubkey,
    pub token_mint_b: Pubkey,
    pub token_owner_account_a: Pubkey,
    pub token_owner_account_b: Pubkey,
    pub token_vault_a: Pubkey,
    pub token_vault_b: Pubkey,
    pub tick_array_lower: Pubkey,
    pub tick_array_upper: Pubkey,
    pub remaining_accounts: Vec<Pubkey>,
}

impl_unified_event!(WhirlpoolIncreaseLiquidityV2Event,);

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct WhirlpoolCollectFeesEvent {
    pub metadata: EventMetadata,
    pub whirlpool: Pubkey,
    pub position_authority: Pubkey,
    pub position: Pubkey,
    pub position_token_account: Pubkey,
    pub token_owner_account_a: Pubkey,
    pub token_vault_a: Pubkey,
    pub token_owner_account_b: Pubkey,
    pub token_vault_b: Pubkey,
    pub token_program: Pubkey,
}

impl_unified_event!(WhirlpoolCollectFeesEvent,);

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct WhirlpoolCollectFeesV2Event {
    pub metadata: EventMetadata,
    pub remaining_accounts_info: Option<RemainingAccountsInfo>,
    pub whirlpool: Pubkey,
    pub position_authority: Pubkey,
    pub position: Pubkey,
    pub position_token_account: Pubkey,
    pub token_mint_a: Pubkey,
    pub token_mint_b: Pubkey,
    pub token_owner_account_a: Pubkey,
    pub token_vault_a: Pubkey,
    pub token_owner_account_b: Pubkey,
    pub token_vault_b: Pubkey,
    pub token_program_a: Pubkey,
    pub token_program_b: Pubkey,
    pub memo_program: Pubkey,
    pub remaining_accounts: Vec<Pubkey>,
}

impl_unified_event!(WhirlpoolCollectFeesV2Event,);

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct WhirlpoolCollectProtocolFeesEvent {
    pub metadata: EventMetadata,
    pub whirlpool_config: Pubkey,
    pub whirlpool: Pubkey,
    pub collect_protocol_fees_authority: Pubkey,
    pub token_vault_a: Pubkey,
    pub token_vault_b: Pubkey,
    pub token_destination_a: Pubkey,
    pub token_destination_b: Pubkey,
    pub token_program: Pubkey,
}

impl_unified_event!(WhirlpoolCollectProtocolFeesEvent,);

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct WhirlpoolCollectProtocolFeesV2Event {
    pub metadata: EventMetadata,
    pub remaining_accounts_info: Option<RemainingAccountsInfo>,
    pub whirlpool_config: Pubkey,
    pub whirlpool: Pubkey,
    pub collect_protocol_fees_authority: Pubkey,
    pub token_mint_a: Pubkey,
    pub token_mint_b: Pubkey,
    pub token_vault_a: Pubkey,
    pub token_vault_b: Pubkey,
    pub token_destination_a: Pubkey,
    pub token_destination_b: Pubkey,
    pub token_program_a: Pubkey,
    pub token_program_b: Pubkey,
    pub memo_program: Pubkey,
    pub remaining_accounts: Vec<Pubkey>,
}

impl_unified_event!(WhirlpoolCollectProtocolFeesV2Event,);

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct WhirlpoolSwapEvent {
    pub metadata: EventMetadata,
    pub amount: u64,
    pub other_amount_threshold: u64,
    pub sqrt_price_limit: u128,
    pub amount_specified_is_input: bool,
    pub a_to_b: bool,
    pub token_program: Pubkey,
    pub token_authority: Pubkey,
    pub whirlpool: Pubkey,
    pub token_owner_account_a: Pubkey,
    pub token_vault_a: Pubkey,
    pub token_owner_account_b: Pubkey,
    pub token_vault_b: Pubkey,
    pub tick_array0: Pubkey,
    pub tick_array1: Pubkey,
    pub tick_array2: Pubkey,
    pub oracle: Pubkey,
    pub remaining_accounts: Vec<Pubkey>,
}

impl_unified_event!(WhirlpoolSwapEvent,);

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct WhirlpoolTwoHopSwapEvent {
    pub metadata: EventMetadata,
    pub amount: u64,
    pub other_amount_threshold: u64,
    pub amount_specified_is_input: bool,
    pub a_to_b_one: bool,
    pub a_to_b_two: bool,
    pub sqrt_price_limit_one: u128,
    pub sqrt_price_limit_two: u128,
    pub token_program: Pubkey,
    pub token_authority: Pubkey,
    pub whirlpool_one: Pubkey,
    pub whirlpool_two: Pubkey,
    pub token_owner_account_one_a: Pubkey,
    pub token_vault_one_a: Pubkey,
    pub token_owner_account_one_b: Pubkey,
    pub token_vault_one_b: Pubkey,
    pub token_owner_account_two_a: Pubkey,
    pub token_vault_two_a: Pubkey,
    pub token_owner_account_two_b: Pubkey,
    pub token_vault_two_b: Pubkey,
    pub tick_array_one_0: Pubkey,
    pub tick_array_one_1: Pubkey,
    pub tick_array_one_2: Pubkey,
    pub tick_array_two_0: Pubkey,
    pub tick_array_two_1: Pubkey,
    pub tick_array_two_2: Pubkey,
    pub oracle_one: Pubkey,
    pub oracle_two: Pubkey,
    pub remaining_accounts: Vec<Pubkey>,
}

impl_unified_event!(WhirlpoolTwoHopSwapEvent,);

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct WhirlpoolTwoHopSwapV2Event {
    pub metadata: EventMetadata,
    pub amount: u64,
    pub other_amount_threshold: u64,
    pub amount_specified_is_input: bool,
    pub a_to_b_one: bool,
    pub a_to_b_two: bool,
    pub whirlpool_one: Pubkey,
    pub whirlpool_two: Pubkey,
    pub token_mint_input: Pubkey,
    pub token_mint_intermediate: Pubkey,
    pub token_mint_output: Pubkey,
    pub token_program_input: Pubkey,
    pub token_program_intermediate: Pubkey,
    pub token_program_output: Pubkey,
    pub token_owner_account_input: Pubkey,
    pub token_vault_one_input: Pubkey,
    pub token_vault_one_intermediate: Pubkey,
    pub token_vault_two_intermediate: Pubkey,
    pub token_vault_two_output: Pubkey,
    pub token_owner_account_output: Pubkey,
    pub token_authority: Pubkey,
    pub tick_array_one_0: Pubkey,
    pub tick_array_one_1: Pubkey,
    pub tick_array_one_2: Pubkey,
    pub tick_array_two_0: Pubkey,
    pub tick_array_two_1: Pubkey,
    pub tick_array_two_2: Pubkey,
    pub oracle_one: Pubkey,
    pub oracle_two: Pubkey,
    pub memo_program: Pubkey,
    pub remaining_accounts: Vec<Pubkey>,
}

impl_unified_event!(WhirlpoolTwoHopSwapV2Event,);

/// Swap v2
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct WhirlpoolSwapV2Event {
    pub metadata: EventMetadata,
    pub amount: u64,
    pub other_amount_threshold: u64,
    pub sqrt_price_limit: u128,
    pub amount_specified_is_input: bool,
    pub a_to_b: bool,
    pub remaining_accounts_info: Option<RemainingAccountsInfo>,
    pub token_program_a: Pubkey,
    pub token_program_b: Pubkey,
    pub memo_program: Pubkey,
    pub token_authority: Pubkey,
    pub whirlpool: Pubkey,
    pub token_mint_a: Pubkey,
    pub token_mint_b: Pubkey,
    pub token_owner_account_a: Pubkey,
    pub token_vault_a: Pubkey,
    pub token_owner_account_b: Pubkey,
    pub token_vault_b: Pubkey,
    pub tick_array0: Pubkey,
    pub tick_array1: Pubkey,
    pub tick_array2: Pubkey,
    pub oracle: Pubkey,
    pub remaining_accounts: Vec<Pubkey>,
}

impl_unified_event!(WhirlpoolSwapV2Event,);

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, BorshDeserialize)]
pub struct WhirlpoolConfigAccountEvent {
    #[borsh(skip)]
    pub metadata: EventMetadata,
    pub pubkey: Pubkey,
    pub executable: bool,
    pub lamports: u64,
    pub owner: Pubkey,
    pub rent_epoch: u64,
    pub whirlpool_config: WhirlpoolConfig,
}
impl_unified_event!(WhirlpoolConfigAccountEvent,);

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, BorshDeserialize)]
pub struct WhirlpoolPoolStateAccountEvent {
    #[borsh(skip)]
    pub metadata: EventMetadata,
    pub pubkey: Pubkey,
    pub executable: bool,
    pub lamports: u64,
    pub owner: Pubkey,
    pub rent_epoch: u64,
    #[serde(skip)]
    pub whirlpool_pool_state: WhirlpoolPoolState,
}
impl_unified_event!(WhirlpoolPoolStateAccountEvent,);

#[derive(Clone, Debug, Default, PartialEq, Eq, BorshDeserialize, Serialize, Deserialize)]
pub struct WhirlpoolTickArrayStateAccountEvent {
    #[borsh(skip)]
    pub metadata: EventMetadata,
    pub pubkey: Pubkey,
    pub executable: bool,
    pub lamports: u64,
    pub owner: Pubkey,
    pub rent_epoch: u64,
    #[serde(skip)]
    pub tick_array_state: TickArrayState,
}
impl_unified_event!(WhirlpoolTickArrayStateAccountEvent,);

#[derive(Clone, Debug, PartialEq, Eq, BorshDeserialize, Serialize, Deserialize)]
pub struct WhirlpoolOracleStateAccountEvent {
    #[borsh(skip)]
    pub metadata: EventMetadata,
    pub pubkey: Pubkey,
    pub executable: bool,
    pub lamports: u64,
    pub owner: Pubkey,
    pub rent_epoch: u64,
    #[serde(skip)]
    pub oracle_state: OracleState,
}
impl_unified_event!(WhirlpoolOracleStateAccountEvent,);

/// Event discriminator constants
pub mod discriminators {
    // Instruction discriminators
    pub const INITIALIZE_POOL: &[u8] = &[95, 180, 10, 172, 84, 174, 232, 40];
    pub const OPEN_POSITION: &[u8] = &[135, 128, 47, 77, 15, 152, 240, 49];
    pub const OPEN_POSITION_WITH_METADATA: &[u8] = &[242, 29, 134, 48, 58, 110, 14, 60];
    pub const INCREASE_LIQUIDITY: &[u8] = &[46, 156, 243, 118, 13, 205, 251, 178];
    pub const DECREASE_LIQUIDITY: &[u8] = &[160, 38, 208, 111, 104, 91, 44, 1];
    pub const COLLECT_FEES: &[u8] = &[164, 152, 207, 99, 30, 186, 19, 182];
    pub const COLLECT_PROTOCOL_FEES: &[u8] = &[22, 67, 23, 98, 150, 178, 70, 220];
    pub const SWAP: &[u8] = &[248, 198, 158, 145, 225, 117, 135, 200];
    pub const TWO_HOP_SWAP: &[u8] = &[195, 96, 237, 108, 68, 162, 219, 230];
    pub const COLLECT_FEES_V2: &[u8] = &[207, 117, 95, 191, 229, 180, 226, 15];
    pub const COLLECT_PROTOCOL_FEES_V2: &[u8] = &[103, 128, 222, 134, 114, 200, 22, 200];
    pub const INCREASE_LIQUIDITY_V2: &[u8] = &[133, 29, 89, 223, 69, 238, 176, 10];
    pub const DECREASE_LIQUIDITY_V2: &[u8] = &[58, 127, 188, 62, 79, 82, 196, 96];
    pub const INITIALIZE_POOL_V2: &[u8] = &[207, 45, 87, 242, 27, 63, 204, 67];
    pub const SWAP_V2: &[u8] = &[43, 4, 237, 11, 26, 201, 30, 98];
    pub const TWO_HOP_SWAP_V2: &[u8] = &[186, 143, 209, 29, 254, 2, 194, 117];

    // Account discriminators
    pub const WHIRLPOOLS_CONFIG: &[u8] = &[157, 20, 49, 224, 217, 87, 193, 254];
    pub const POOL_STATE: &[u8] = &[63, 149, 209, 12, 225, 128, 99, 9];
    pub const TICK_ARRAY_STATE: &[u8] = &[69, 97, 189, 190, 110, 7, 66, 187];
    pub const ORACLE_STATE: &[u8] = &[139, 194, 131, 179, 140, 179, 229, 244];
}
