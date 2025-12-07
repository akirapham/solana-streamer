use crate::streaming::event_parser::{
    common::{read_u64_le, EventMetadata, EventType, ProtocolType},
    core::event_parser::GenericEventParseConfig,
    protocols::meteora_dlmm::{discriminators, MeteoraDlmmSwapEvent},
    UnifiedEvent,
};
use solana_sdk::pubkey::Pubkey;

/// Meteora DLMM program ID
pub const METEORA_DLMM_PROGRAM_ID: Pubkey =
    solana_sdk::pubkey!("LBUZKhRxPF3XUpBCjp4YzTKgLccjZhTSDM9YuVaPwxo");

// Configure swap event parsers
pub const CONFIGS: &[GenericEventParseConfig] = &[
    GenericEventParseConfig {
        program_id: METEORA_DLMM_PROGRAM_ID,
        protocol_type: ProtocolType::MeteoraDlmm,
        inner_instruction_discriminator: &[],
        instruction_discriminator: discriminators::SWAP,
        event_type: EventType::MeteoraDlmmSwap,
        inner_instruction_parser: None,
        instruction_parser: Some(parse_swap_instruction),
        requires_inner_instruction: false,
    },
    GenericEventParseConfig {
        program_id: METEORA_DLMM_PROGRAM_ID,
        protocol_type: ProtocolType::MeteoraDlmm,
        inner_instruction_discriminator: &[],
        instruction_discriminator: discriminators::SWAP2,
        event_type: EventType::MeteoraDlmmSwap,
        inner_instruction_parser: None,
        instruction_parser: Some(parse_swap2_instruction),
        requires_inner_instruction: false,
    },
];

/// Parse swap instruction event
/// Account structure from IDL:
/// 0: lb_pair
/// 1: bin_array_bitmap_extension (optional)
/// 2: reserve_x
/// 3: reserve_y
/// 4: user_token_in
/// 5: user_token_out
/// 6: token_x_mint
/// 7: token_y_mint
/// 8: oracle
/// 9: host_fee_in (optional)
/// 10: user
/// 11: token_x_program
/// 12: token_y_program
fn parse_swap_instruction(
    data: &[u8],
    accounts: &[Pubkey],
    metadata: EventMetadata,
) -> Option<Box<dyn UnifiedEvent>> {
    if data.len() < 16 || accounts.len() < 13 {
        return None;
    }

    let amount_in = read_u64_le(data, 0)?;
    let min_amount_out = read_u64_le(data, 8)?;

    Some(Box::new(MeteoraDlmmSwapEvent {
        metadata,
        amount_in,
        min_amount_out,
        lb_pair: accounts[0],
        reserve_x: accounts[2],
        reserve_y: accounts[3],
        user_token_in: accounts[4],
        user_token_out: accounts[5],
        token_x_mint: accounts[6],
        token_y_mint: accounts[7],
        oracle: accounts[8],
        user: accounts[10],
        token_x_program: accounts[11],
        token_y_program: accounts[12],
    }))
}

/// Parse swap2 instruction event (same account structure as swap)
fn parse_swap2_instruction(
    data: &[u8],
    accounts: &[Pubkey],
    metadata: EventMetadata,
) -> Option<Box<dyn UnifiedEvent>> {
    // swap2 has same structure as swap, just reuse the parser
    parse_swap_instruction(data, accounts, metadata)
}
