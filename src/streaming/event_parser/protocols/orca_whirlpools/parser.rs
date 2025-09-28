use crate::streaming::event_parser::{
    common::{
        read_i32_le, read_option_bool, read_u128_le, read_u16_le, read_u64_le, read_u8_le,
        EventMetadata, EventType, ProtocolType,
    },
    core::event_parser::GenericEventParseConfig,
    protocols::orca_whirlpools::{
        discriminators,
        types::{RemainingAccountsInfo, WhirlpoolBumps},
        WhirlpoolCollectFeesEvent, WhirlpoolCollectFeesV2Event, WhirlpoolCollectProtocolFeesEvent,
        WhirlpoolCollectProtocolFeesV2Event, WhirlpoolDecreaseLiquidityEvent,
        WhirlpoolDecreaseLiquidityV2Event, WhirlpoolIncreaseLiquidityEvent,
        WhirlpoolIncreaseLiquidityV2Event, WhirlpoolInitializePoolEvent,
        WhirlpoolInitializePoolV2Event, WhirlpoolSwapEvent, WhirlpoolSwapV2Event,
        WhirlpoolTwoHopSwapEvent, WhirlpoolTwoHopSwapV2Event,
    },
    UnifiedEvent,
};
use borsh::BorshDeserialize;
use solana_sdk::pubkey::Pubkey;

/// ORCA WHIRLPOOLS
pub const ORCA_WHIRLPOOL_PROGRAM_ID: Pubkey =
    solana_sdk::pubkey!("whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc");

// instruction list
/*
* 1. initialize_pool
* 2. open_position : dont care
* 3. open_position_with_metadata: dont care
* 4. increase_liquidity
* 5. decrease_liquidity
* 6. collect_fees
* 7. collect_protocol_fees
* 8. swap
* 9. two_hop_swap
* 10. collect_fees_v2
* 11. collect_protocol_fees_v2
* 12. decrease_liquidity_v2
* 13. increase_liquidity_v2
* 14. initialize_pool_v2
* 15. swap_v2
* 16. two_hop_swap_v2
*/

// 配置所有事件类型
pub const CONFIGS: &[GenericEventParseConfig] = &[
    GenericEventParseConfig {
        program_id: ORCA_WHIRLPOOL_PROGRAM_ID,
        protocol_type: ProtocolType::OrcaWhirlpools,
        inner_instruction_discriminator: &[],
        instruction_discriminator: discriminators::INITIALIZE_POOL,
        event_type: EventType::OrcaWhirlpoolsInitializePool,
        inner_instruction_parser: None,
        instruction_parser: Some(parse_initialize_pool_instruction),
        requires_inner_instruction: false,
    },
    GenericEventParseConfig {
        program_id: ORCA_WHIRLPOOL_PROGRAM_ID,
        protocol_type: ProtocolType::OrcaWhirlpools,
        inner_instruction_discriminator: &[],
        instruction_discriminator: discriminators::INITIALIZE_POOL_V2,
        event_type: EventType::OrcaWhirlpoolsInitializePoolV2,
        inner_instruction_parser: None,
        instruction_parser: Some(parse_initialize_pool_v2_instruction),
        requires_inner_instruction: false,
    },
    GenericEventParseConfig {
        program_id: ORCA_WHIRLPOOL_PROGRAM_ID,
        protocol_type: ProtocolType::OrcaWhirlpools,
        inner_instruction_discriminator: &[],
        instruction_discriminator: discriminators::INCREASE_LIQUIDITY,
        event_type: EventType::OrcaWhirlpoolsIncreaseLiquidity,
        inner_instruction_parser: None,
        instruction_parser: Some(parse_increase_liquidity_instruction),
        requires_inner_instruction: false,
    },
    GenericEventParseConfig {
        program_id: ORCA_WHIRLPOOL_PROGRAM_ID,
        protocol_type: ProtocolType::OrcaWhirlpools,
        inner_instruction_discriminator: &[],
        instruction_discriminator: discriminators::INCREASE_LIQUIDITY_V2,
        event_type: EventType::OrcaWhirlpoolsIncreaseLiquidityV2,
        inner_instruction_parser: None,
        instruction_parser: Some(parse_increase_liquidity_v2_instruction),
        requires_inner_instruction: false,
    },
    GenericEventParseConfig {
        program_id: ORCA_WHIRLPOOL_PROGRAM_ID,
        protocol_type: ProtocolType::OrcaWhirlpools,
        inner_instruction_discriminator: &[],
        instruction_discriminator: discriminators::DECREASE_LIQUIDITY,
        event_type: EventType::OrcaWhirlpoolsDecreaseLiquidity,
        inner_instruction_parser: None,
        instruction_parser: Some(parse_decrease_liquidity_instruction),
        requires_inner_instruction: false,
    },
    GenericEventParseConfig {
        program_id: ORCA_WHIRLPOOL_PROGRAM_ID,
        protocol_type: ProtocolType::OrcaWhirlpools,
        inner_instruction_discriminator: &[],
        instruction_discriminator: discriminators::DECREASE_LIQUIDITY_V2,
        event_type: EventType::OrcaWhirlpoolsDecreaseLiquidityV2,
        inner_instruction_parser: None,
        instruction_parser: Some(parse_decrease_liquidity_v2_instruction),
        requires_inner_instruction: false,
    },
    GenericEventParseConfig {
        program_id: ORCA_WHIRLPOOL_PROGRAM_ID,
        protocol_type: ProtocolType::OrcaWhirlpools,
        inner_instruction_discriminator: &[],
        instruction_discriminator: discriminators::SWAP,
        event_type: EventType::OrcaWhirlpoolsSwap,
        inner_instruction_parser: None,
        instruction_parser: Some(parse_swap_instruction),
        requires_inner_instruction: false,
    },
    GenericEventParseConfig {
        program_id: ORCA_WHIRLPOOL_PROGRAM_ID,
        protocol_type: ProtocolType::OrcaWhirlpools,
        inner_instruction_discriminator: &[],
        instruction_discriminator: discriminators::SWAP_V2,
        event_type: EventType::OrcaWhirlpoolsSwapV2,
        inner_instruction_parser: None,
        instruction_parser: Some(parse_swap_v2_instruction),
        requires_inner_instruction: false,
    },
    GenericEventParseConfig {
        program_id: ORCA_WHIRLPOOL_PROGRAM_ID,
        protocol_type: ProtocolType::OrcaWhirlpools,
        inner_instruction_discriminator: &[],
        instruction_discriminator: discriminators::TWO_HOP_SWAP,
        event_type: EventType::OrcaWhirlpoolsTwoHopSwap,
        inner_instruction_parser: None,
        instruction_parser: Some(parse_two_hop_swap_instruction),
        requires_inner_instruction: false,
    },
    GenericEventParseConfig {
        program_id: ORCA_WHIRLPOOL_PROGRAM_ID,
        protocol_type: ProtocolType::OrcaWhirlpools,
        inner_instruction_discriminator: &[],
        instruction_discriminator: discriminators::TWO_HOP_SWAP_V2,
        event_type: EventType::OrcaWhirlpoolsTwoHopSwapV2,
        inner_instruction_parser: None,
        instruction_parser: Some(parse_two_hop_swap_v2_instruction),
        requires_inner_instruction: false,
    },
    GenericEventParseConfig {
        program_id: ORCA_WHIRLPOOL_PROGRAM_ID,
        protocol_type: ProtocolType::OrcaWhirlpools,
        inner_instruction_discriminator: &[],
        instruction_discriminator: discriminators::COLLECT_FEES,
        event_type: EventType::OrcaWhirlpoolsCollectFees,
        inner_instruction_parser: None,
        instruction_parser: Some(parse_collect_fees_instruction),
        requires_inner_instruction: false,
    },
    GenericEventParseConfig {
        program_id: ORCA_WHIRLPOOL_PROGRAM_ID,
        protocol_type: ProtocolType::OrcaWhirlpools,
        inner_instruction_discriminator: &[],
        instruction_discriminator: discriminators::COLLECT_FEES_V2,
        event_type: EventType::OrcaWhirlpoolsCollectFeesV2,
        inner_instruction_parser: None,
        instruction_parser: Some(parse_collect_fees_v2_instruction),
        requires_inner_instruction: false,
    },
    GenericEventParseConfig {
        program_id: ORCA_WHIRLPOOL_PROGRAM_ID,
        protocol_type: ProtocolType::OrcaWhirlpools,
        inner_instruction_discriminator: &[],
        instruction_discriminator: discriminators::COLLECT_PROTOCOL_FEES,
        event_type: EventType::OrcaWhirlpoolsCollectProtocolFees,
        inner_instruction_parser: None,
        instruction_parser: Some(parse_collect_protocol_fees_instruction),
        requires_inner_instruction: false,
    },
    GenericEventParseConfig {
        program_id: ORCA_WHIRLPOOL_PROGRAM_ID,
        protocol_type: ProtocolType::OrcaWhirlpools,
        inner_instruction_discriminator: &[],
        instruction_discriminator: discriminators::COLLECT_PROTOCOL_FEES_V2,
        event_type: EventType::OrcaWhirlpoolsCollectProtocolFeesV2,
        inner_instruction_parser: None,
        instruction_parser: Some(parse_collect_protocol_fees_v2_instruction),
        requires_inner_instruction: false,
    },
];
fn parse_initialize_pool_instruction(
    data: &[u8],
    accounts: &[Pubkey],
    metadata: EventMetadata,
) -> Option<Box<dyn UnifiedEvent>> {
    if data.len() < 19 || accounts.len() < 14 {
        return None;
    }

    let bumps = WhirlpoolBumps { whirlpool_bump: data[0] };
    let tick_spacing = read_u16_le(data, 1)?;
    let initial_sqrt_price = read_u128_le(data, 3)?;

    Some(Box::new(WhirlpoolInitializePoolEvent {
        metadata,
        bumps,
        tick_spacing,
        initial_sqrt_price,
        whirlpools_config: accounts[0],
        token_mint_a: accounts[1],
        token_mint_b: accounts[2],
        funder: accounts[3],
        whirlpool: accounts[4],
        token_vault_a: accounts[5],
        token_vault_b: accounts[6],
        fee_tier: accounts[7],
        token_program: accounts[8],
        system_program: accounts[9],
        rent: accounts[10],
    }))
}

fn parse_initialize_pool_v2_instruction(
    data: &[u8],
    accounts: &[Pubkey],
    metadata: EventMetadata,
) -> Option<Box<dyn UnifiedEvent>> {
    if data.len() < 19 || accounts.len() < 16 {
        return None;
    }

    let tick_spacing = read_u16_le(data, 0)?;
    let initial_sqrt_price = read_u128_le(data, 2)?;

    // Extract account keys based on the struct definition
    let whirlpools_config = accounts.get(0).copied()?;
    let token_mint_a = accounts.get(1).copied()?;
    let token_mint_b = accounts.get(2).copied()?;
    let token_badge_a = accounts.get(3).copied()?;
    let token_badge_b = accounts.get(4).copied()?;
    let funder = accounts.get(5).copied()?;
    let whirlpool = accounts.get(6).copied()?;
    let token_vault_a = accounts.get(7).copied()?;
    let token_vault_b = accounts.get(8).copied()?;
    let fee_tier = accounts.get(9).copied()?;
    let token_program_a = accounts.get(10).copied()?;
    let token_program_b = accounts.get(11).copied()?;
    let system_program = accounts.get(12).copied()?;
    let rent = accounts.get(13).copied()?;

    Some(Box::new(WhirlpoolInitializePoolV2Event {
        metadata,
        tick_spacing,
        initial_sqrt_price,
        whirlpools_config,
        token_mint_a,
        token_mint_b,
        token_badge_a,
        token_badge_b,
        funder,
        whirlpool,
        token_vault_a,
        token_vault_b,
        fee_tier,
        token_program_a,
        token_program_b,
        system_program,
        rent,
    }))
}

fn parse_increase_liquidity_instruction(
    data: &[u8],
    accounts: &[Pubkey],
    metadata: EventMetadata,
) -> Option<Box<dyn UnifiedEvent>> {
    if data.len() < 32 || accounts.len() < 14 {
        return None;
    }

    let liquidity_amount = read_u128_le(data, 0)?;
    let token_max_a = read_u64_le(data, 16)?;
    let token_max_b = read_u64_le(data, 24)?;

    Some(Box::new(WhirlpoolIncreaseLiquidityEvent {
        metadata,
        liquidity_amount,
        token_max_a,
        token_max_b,
        whirlpool: accounts[0],
        token_program: accounts[1],
        position_authority: accounts[2],
        position: accounts[3],
        position_token_account: accounts[4],
        token_owner_account_a: accounts[5],
        token_owner_account_b: accounts[6],
        token_vault_a: accounts[7],
        token_vault_b: accounts[8],
        tick_array_lower: accounts[9],
        tick_array_upper: accounts[10],
    }))
}

fn parse_increase_liquidity_v2_instruction(
    data: &[u8],
    accounts: &[Pubkey],
    metadata: EventMetadata,
) -> Option<Box<dyn UnifiedEvent>> {
    if data.len() < 32 || accounts.len() < 19 {
        return None;
    }

    let liquidity_amount = read_u128_le(data, 0)?;
    let token_max_a = read_u64_le(data, 16)?;
    let token_max_b = read_u64_le(data, 24)?;

    // Parse remaining accounts info if present
    let mut remaining_accounts_info = None;
    let offset = 32;

    if data.len() > offset {
        // Try to parse RemainingAccountsInfo
        if let Ok(info) = RemainingAccountsInfo::try_from_slice(&data[offset..]) {
            remaining_accounts_info = Some(info);
        }
    }

    // Extract account keys based on the struct definition
    let whirlpool = accounts.get(0).copied()?;
    let token_program_a = accounts.get(1).copied()?;
    let token_program_b = accounts.get(2).copied()?;
    let memo_program = accounts.get(3).copied()?;
    let position_authority = accounts.get(4).copied()?;
    let position = accounts.get(5).copied()?;
    let position_token_account = accounts.get(6).copied()?;
    let token_mint_a = accounts.get(7).copied()?;
    let token_mint_b = accounts.get(8).copied()?;
    let token_owner_account_a = accounts.get(9).copied()?;
    let token_owner_account_b = accounts.get(10).copied()?;
    let token_vault_a = accounts.get(11).copied()?;
    let token_vault_b = accounts.get(12).copied()?;
    let tick_array_lower = accounts.get(13).copied()?;
    let tick_array_upper = accounts.get(14).copied()?;
    let remaining_accounts = accounts.get(15..).unwrap_or(&[]).to_vec();

    Some(Box::new(WhirlpoolIncreaseLiquidityV2Event {
        metadata,
        liquidity_amount,
        token_max_a,
        token_max_b,
        remaining_accounts_info,
        whirlpool,
        token_program_a,
        token_program_b,
        memo_program,
        position_authority,
        position,
        position_token_account,
        token_mint_a,
        token_mint_b,
        token_owner_account_a,
        token_owner_account_b,
        token_vault_a,
        token_vault_b,
        tick_array_lower,
        tick_array_upper,
        remaining_accounts,
    }))
}

fn parse_decrease_liquidity_instruction(
    data: &[u8],
    accounts: &[Pubkey],
    metadata: EventMetadata,
) -> Option<Box<dyn UnifiedEvent>> {
    if data.len() < 32 || accounts.len() < 14 {
        return None;
    }

    let liquidity_amount = read_u128_le(data, 0)?;
    let token_min_a = read_u64_le(data, 16)?;
    let token_min_b = read_u64_le(data, 24)?;

    Some(Box::new(WhirlpoolDecreaseLiquidityEvent {
        metadata,
        liquidity_amount,
        token_min_a,
        token_min_b,
        whirlpool: accounts[0],
        token_program: accounts[1],
        position_authority: accounts[2],
        position: accounts[3],
        position_token_account: accounts[4],
        token_owner_account_a: accounts[5],
        token_owner_account_b: accounts[6],
        token_vault_a: accounts[7],
        token_vault_b: accounts[8],
        tick_array_lower: accounts[9],
        tick_array_upper: accounts[10],
    }))
}

fn parse_decrease_liquidity_v2_instruction(
    data: &[u8],
    accounts: &[Pubkey],
    metadata: EventMetadata,
) -> Option<Box<dyn UnifiedEvent>> {
    if data.len() < 32 || accounts.len() < 19 {
        return None;
    }

    let liquidity_amount = read_u128_le(data, 0)?;
    let token_min_a = read_u64_le(data, 16)?;
    let token_min_b = read_u64_le(data, 24)?;

    // Parse remaining accounts info if present
    let mut remaining_accounts_info = None;
    let offset = 32;

    if data.len() > offset {
        // Try to parse RemainingAccountsInfo
        if let Ok(info) = RemainingAccountsInfo::try_from_slice(&data[offset..]) {
            remaining_accounts_info = Some(info);
        }
    }

    // Extract account keys based on the struct definition
    let whirlpool = accounts.get(0).copied()?;
    let token_program_a = accounts.get(1).copied()?;
    let token_program_b = accounts.get(2).copied()?;
    let memo_program = accounts.get(3).copied()?;
    let position_authority = accounts.get(4).copied()?;
    let position = accounts.get(5).copied()?;
    let position_token_account = accounts.get(6).copied()?;
    let token_mint_a = accounts.get(7).copied()?;
    let token_mint_b = accounts.get(8).copied()?;
    let token_owner_account_a = accounts.get(9).copied()?;
    let token_owner_account_b = accounts.get(10).copied()?;
    let token_vault_a = accounts.get(11).copied()?;
    let token_vault_b = accounts.get(12).copied()?;
    let tick_array_lower = accounts.get(13).copied()?;
    let tick_array_upper = accounts.get(14).copied()?;
    let remaining_accounts = accounts.get(15..).unwrap_or(&[]).to_vec();

    Some(Box::new(WhirlpoolDecreaseLiquidityV2Event {
        metadata,
        liquidity_amount,
        token_min_a,
        token_min_b,
        remaining_accounts_info,
        whirlpool,
        token_program_a,
        token_program_b,
        memo_program,
        position_authority,
        position,
        position_token_account,
        token_mint_a,
        token_mint_b,
        token_owner_account_a,
        token_owner_account_b,
        token_vault_a,
        token_vault_b,
        tick_array_lower,
        tick_array_upper,
        remaining_accounts,
    }))
}

fn parse_swap_instruction(
    data: &[u8],
    accounts: &[Pubkey],
    metadata: EventMetadata,
) -> Option<Box<dyn UnifiedEvent>> {
    if data.len() < 34 || accounts.len() < 15 {
        return None;
    }

    let amount = read_u64_le(data, 0)?;
    let other_amount_threshold = read_u64_le(data, 8)?;
    let sqrt_price_limit = read_u128_le(data, 16)?;
    let amount_specified_is_input = read_u8_le(data, 32)? == 1;
    let a_to_b = read_u8_le(data, 33)? == 1;

    // Extract account keys based on the struct definition
    let token_program = accounts.get(0).copied()?;
    let token_authority = accounts.get(1).copied()?;
    let whirlpool = accounts.get(2).copied()?;
    let token_owner_account_a = accounts.get(3).copied()?;
    let token_vault_a = accounts.get(4).copied()?;
    let token_owner_account_b = accounts.get(5).copied()?;
    let token_vault_b = accounts.get(6).copied()?;
    let tick_array0 = accounts.get(7).copied()?;
    let tick_array1 = accounts.get(8).copied()?;
    let tick_array2 = accounts.get(9).copied()?;
    let oracle = accounts.get(10).copied()?;
    let remaining_accounts = accounts.get(11..).unwrap_or(&[]).to_vec();

    Some(Box::new(WhirlpoolSwapEvent {
        metadata,
        amount,
        other_amount_threshold,
        sqrt_price_limit,
        amount_specified_is_input,
        a_to_b,
        token_program,
        token_authority,
        whirlpool,
        token_owner_account_a,
        token_vault_a,
        token_owner_account_b,
        token_vault_b,
        tick_array0,
        tick_array1,
        tick_array2,
        oracle,
        remaining_accounts,
    }))
}

fn parse_swap_v2_instruction(
    data: &[u8],
    accounts: &[Pubkey],
    metadata: EventMetadata,
) -> Option<Box<dyn UnifiedEvent>> {
    if data.len() < 34 || accounts.len() < 15 {
        return None;
    }

    let amount = read_u64_le(data, 0)?;
    let other_amount_threshold = read_u64_le(data, 8)?;
    let sqrt_price_limit = read_u128_le(data, 16)?;
    let amount_specified_is_input = read_u8_le(data, 32)? == 1;
    let a_to_b = read_u8_le(data, 33)? == 1;

    // Parse remaining accounts info if present
    let mut remaining_accounts_info = None;
    let offset = 34;

    if data.len() > offset {
        // Try to parse RemainingAccountsInfo
        if let Ok(info) = RemainingAccountsInfo::try_from_slice(&data[offset..]) {
            remaining_accounts_info = Some(info);
        }
    }

    // Extract account keys based on the struct definition
    let token_program_a = accounts.get(0).copied()?;
    let token_program_b = accounts.get(1).copied()?;
    let memo_program = accounts.get(2).copied()?;
    let token_authority = accounts.get(3).copied()?;
    let whirlpool = accounts.get(4).copied()?;
    let token_mint_a = accounts.get(5).copied()?;
    let token_mint_b = accounts.get(6).copied()?;
    let token_owner_account_a = accounts.get(7).copied()?;
    let token_vault_a = accounts.get(8).copied()?;
    let token_owner_account_b = accounts.get(9).copied()?;
    let token_vault_b = accounts.get(10).copied()?;
    let tick_array0 = accounts.get(11).copied()?;
    let tick_array1 = accounts.get(12).copied()?;
    let tick_array2 = accounts.get(13).copied()?;
    let oracle = accounts.get(14).copied()?;
    let remaining_accounts = accounts.get(15..).unwrap_or(&[]).to_vec();

    Some(Box::new(WhirlpoolSwapV2Event {
        metadata,
        amount,
        other_amount_threshold,
        sqrt_price_limit,
        amount_specified_is_input,
        a_to_b,
        remaining_accounts_info,
        token_program_a,
        token_program_b,
        memo_program,
        token_authority,
        whirlpool,
        token_mint_a,
        token_mint_b,
        token_owner_account_a,
        token_vault_a,
        token_owner_account_b,
        token_vault_b,
        tick_array0,
        tick_array1,
        tick_array2,
        oracle,
        remaining_accounts,
    }))
}

fn parse_two_hop_swap_instruction(
    data: &[u8],
    accounts: &[Pubkey],
    metadata: EventMetadata,
) -> Option<Box<dyn UnifiedEvent>> {
    if data.len() < 66 || accounts.len() < 22 {
        return None;
    }

    let amount = read_u64_le(data, 0)?;
    let other_amount_threshold = read_u64_le(data, 8)?;
    let amount_specified_is_input = read_u8_le(data, 16)? == 1;
    let a_to_b_one = read_u8_le(data, 17)? == 1;
    let a_to_b_two = read_u8_le(data, 18)? == 1;
    let sqrt_price_limit_one = read_u128_le(data, 19)?;
    let sqrt_price_limit_two = read_u128_le(data, 35)?;

    // Extract account keys based on the struct definition
    let token_program = accounts.get(0).copied()?;
    let token_authority = accounts.get(1).copied()?;
    let whirlpool_one = accounts.get(2).copied()?;
    let whirlpool_two = accounts.get(3).copied()?;
    let token_owner_account_one_a = accounts.get(4).copied()?;
    let token_vault_one_a = accounts.get(5).copied()?;
    let token_owner_account_one_b = accounts.get(6).copied()?;
    let token_vault_one_b = accounts.get(7).copied()?;
    let token_owner_account_two_a = accounts.get(8).copied()?;
    let token_vault_two_a = accounts.get(9).copied()?;
    let token_owner_account_two_b = accounts.get(10).copied()?;
    let token_vault_two_b = accounts.get(11).copied()?;
    let tick_array_one_0 = accounts.get(12).copied()?;
    let tick_array_one_1 = accounts.get(13).copied()?;
    let tick_array_one_2 = accounts.get(14).copied()?;
    let tick_array_two_0 = accounts.get(15).copied()?;
    let tick_array_two_1 = accounts.get(16).copied()?;
    let tick_array_two_2 = accounts.get(17).copied()?;
    let oracle_one = accounts.get(18).copied()?;
    let oracle_two = accounts.get(19).copied()?;
    let remaining_accounts = accounts.get(20..).unwrap_or(&[]).to_vec();

    Some(Box::new(WhirlpoolTwoHopSwapEvent {
        metadata,
        amount,
        other_amount_threshold,
        amount_specified_is_input,
        a_to_b_one,
        a_to_b_two,
        sqrt_price_limit_one,
        sqrt_price_limit_two,
        token_program,
        token_authority,
        whirlpool_one,
        whirlpool_two,
        token_owner_account_one_a,
        token_vault_one_a,
        token_owner_account_one_b,
        token_vault_one_b,
        token_owner_account_two_a,
        token_vault_two_a,
        token_owner_account_two_b,
        token_vault_two_b,
        tick_array_one_0,
        tick_array_one_1,
        tick_array_one_2,
        tick_array_two_0,
        tick_array_two_1,
        tick_array_two_2,
        oracle_one,
        oracle_two,
        remaining_accounts,
    }))
}

fn parse_two_hop_swap_v2_instruction(
    data: &[u8],
    accounts: &[Pubkey],
    metadata: EventMetadata,
) -> Option<Box<dyn UnifiedEvent>> {
    if data.len() < 18 || accounts.len() < 25 {
        return None;
    }

    let amount = read_u64_le(data, 0)?;
    let other_amount_threshold = read_u64_le(data, 8)?;
    let amount_specified_is_input = read_u8_le(data, 16)? == 1;
    let a_to_b_one = read_u8_le(data, 17)? == 1;
    let a_to_b_two = read_u8_le(data, 18)? == 1;

    // Extract account keys based on the struct definition
    let whirlpool_one = accounts.get(0).copied()?;
    let whirlpool_two = accounts.get(1).copied()?;
    let token_mint_input = accounts.get(2).copied()?;
    let token_mint_intermediate = accounts.get(3).copied()?;
    let token_mint_output = accounts.get(4).copied()?;
    let token_program_input = accounts.get(5).copied()?;
    let token_program_intermediate = accounts.get(6).copied()?;
    let token_program_output = accounts.get(7).copied()?;
    let token_owner_account_input = accounts.get(8).copied()?;
    let token_vault_one_input = accounts.get(9).copied()?;
    let token_vault_one_intermediate = accounts.get(10).copied()?;
    let token_vault_two_intermediate = accounts.get(11).copied()?;
    let token_vault_two_output = accounts.get(12).copied()?;
    let token_owner_account_output = accounts.get(13).copied()?;
    let token_authority = accounts.get(14).copied()?;
    let tick_array_one_0 = accounts.get(15).copied()?;
    let tick_array_one_1 = accounts.get(16).copied()?;
    let tick_array_one_2 = accounts.get(17).copied()?;
    let tick_array_two_0 = accounts.get(18).copied()?;
    let tick_array_two_1 = accounts.get(19).copied()?;
    let tick_array_two_2 = accounts.get(20).copied()?;
    let oracle_one = accounts.get(21).copied()?;
    let oracle_two = accounts.get(22).copied()?;
    let memo_program = accounts.get(23).copied()?;
    let remaining_accounts = accounts.get(24..).unwrap_or(&[]).to_vec();

    Some(Box::new(WhirlpoolTwoHopSwapV2Event {
        metadata,
        amount,
        other_amount_threshold,
        amount_specified_is_input,
        a_to_b_one,
        a_to_b_two,
        whirlpool_one,
        whirlpool_two,
        token_mint_input,
        token_mint_intermediate,
        token_mint_output,
        token_program_input,
        token_program_intermediate,
        token_program_output,
        token_owner_account_input,
        token_vault_one_input,
        token_vault_one_intermediate,
        token_vault_two_intermediate,
        token_vault_two_output,
        token_owner_account_output,
        token_authority,
        tick_array_one_0,
        tick_array_one_1,
        tick_array_one_2,
        tick_array_two_0,
        tick_array_two_1,
        tick_array_two_2,
        oracle_one,
        oracle_two,
        memo_program,
        remaining_accounts,
    }))
}

fn parse_collect_fees_instruction(
    _data: &[u8],
    accounts: &[Pubkey],
    metadata: EventMetadata,
) -> Option<Box<dyn UnifiedEvent>> {
    if accounts.len() < 9 {
        return None;
    }

    Some(Box::new(WhirlpoolCollectFeesEvent {
        metadata,
        whirlpool: accounts[0],
        position_authority: accounts[1],
        position: accounts[2],
        position_token_account: accounts[3],
        token_owner_account_a: accounts[4],
        token_vault_a: accounts[5],
        token_owner_account_b: accounts[6],
        token_vault_b: accounts[7],
        token_program: accounts[8],
    }))
}

fn parse_collect_fees_v2_instruction(
    data: &[u8],
    accounts: &[Pubkey],
    metadata: EventMetadata,
) -> Option<Box<dyn UnifiedEvent>> {
    if accounts.len() < 14 {
        return None;
    }

    // Parse remaining accounts info if present
    let mut remaining_accounts_info = None;
    if !data.is_empty() {
        // Try to parse RemainingAccountsInfo
        if let Ok(info) = RemainingAccountsInfo::try_from_slice(data) {
            remaining_accounts_info = Some(info);
        }
    }

    // Extract account keys based on the struct definition
    let whirlpool = accounts.get(0).copied()?;
    let position_authority = accounts.get(1).copied()?;
    let position = accounts.get(2).copied()?;
    let position_token_account = accounts.get(3).copied()?;
    let token_mint_a = accounts.get(4).copied()?;
    let token_mint_b = accounts.get(5).copied()?;
    let token_owner_account_a = accounts.get(6).copied()?;
    let token_vault_a = accounts.get(7).copied()?;
    let token_owner_account_b = accounts.get(8).copied()?;
    let token_vault_b = accounts.get(9).copied()?;
    let token_program_a = accounts.get(10).copied()?;
    let token_program_b = accounts.get(11).copied()?;
    let memo_program = accounts.get(12).copied()?;
    let remaining_accounts = accounts.get(13..).unwrap_or(&[]).to_vec();

    Some(Box::new(WhirlpoolCollectFeesV2Event {
        metadata,
        remaining_accounts_info,
        whirlpool,
        position_authority,
        position,
        position_token_account,
        token_mint_a,
        token_mint_b,
        token_owner_account_a,
        token_vault_a,
        token_owner_account_b,
        token_vault_b,
        token_program_a,
        token_program_b,
        memo_program,
        remaining_accounts,
    }))
}

fn parse_collect_protocol_fees_instruction(
    _data: &[u8],
    accounts: &[Pubkey],
    metadata: EventMetadata,
) -> Option<Box<dyn UnifiedEvent>> {
    if accounts.len() < 8 {
        return None;
    }

    Some(Box::new(WhirlpoolCollectProtocolFeesEvent {
        metadata,
        whirlpool_config: accounts[0],
        whirlpool: accounts[1],
        collect_protocol_fees_authority: accounts[2],
        token_vault_a: accounts[3],
        token_vault_b: accounts[4],
        token_destination_a: accounts[5],
        token_destination_b: accounts[6],
        token_program: accounts[7],
    }))
}

fn parse_collect_protocol_fees_v2_instruction(
    data: &[u8],
    accounts: &[Pubkey],
    metadata: EventMetadata,
) -> Option<Box<dyn UnifiedEvent>> {
    if accounts.len() < 14 {
        return None;
    }

    // Parse remaining accounts info if present
    let mut remaining_accounts_info = None;
    if !data.is_empty() {
        // Try to parse RemainingAccountsInfo
        if let Ok(info) = RemainingAccountsInfo::try_from_slice(data) {
            remaining_accounts_info = Some(info);
        }
    }

    // Extract account keys based on the struct definition
    let whirlpool_config = accounts.get(0).copied()?;
    let whirlpool = accounts.get(1).copied()?;
    let collect_protocol_fees_authority = accounts.get(2).copied()?;
    let token_mint_a = accounts.get(3).copied()?;
    let token_mint_b = accounts.get(4).copied()?;
    let token_vault_a = accounts.get(5).copied()?;
    let token_vault_b = accounts.get(6).copied()?;
    let token_destination_a = accounts.get(7).copied()?;
    let token_destination_b = accounts.get(8).copied()?;
    let token_program_a = accounts.get(9).copied()?;
    let token_program_b = accounts.get(10).copied()?;
    let memo_program = accounts.get(11).copied()?;
    let remaining_accounts = accounts.get(12..).unwrap_or(&[]).to_vec();

    Some(Box::new(WhirlpoolCollectProtocolFeesV2Event {
        metadata,
        remaining_accounts_info,
        whirlpool_config,
        whirlpool,
        collect_protocol_fees_authority,
        token_mint_a,
        token_mint_b,
        token_vault_a,
        token_vault_b,
        token_destination_a,
        token_destination_b,
        token_program_a,
        token_program_b,
        memo_program,
        remaining_accounts,
    }))
}
