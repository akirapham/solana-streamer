use borsh::BorshDeserialize;
use serde::{Deserialize, Serialize};
use solana_sdk::pubkey::Pubkey;

use crate::streaming::{
    event_parser::{
        common::EventMetadata,
        protocols::pumpswap::{PumpSwapGlobalConfigAccountEvent, PumpSwapPoolAccountEvent},
        UnifiedEvent,
    },
    grpc::AccountPretty,
};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, BorshDeserialize)]
pub struct GlobalConfig {
    pub admin: Pubkey,
    pub lp_fee_basis_points: u64,
    pub protocol_fee_basis_points: u64,
    pub disable_flags: u8,
    pub protocol_fee_recipients: [Pubkey; 8],
    pub coin_creator_fee_basis_points: u64,
    pub admin_set_coin_creator_authority: Pubkey,
}

pub const GLOBAL_CONFIG_SIZE: usize = 32 + 8 + 8 + 1 + 32 * 8 + 8 + 32;

pub fn global_config_decode(data: &[u8]) -> Option<GlobalConfig> {
    if data.len() < GLOBAL_CONFIG_SIZE {
        return None;
    }
    borsh::from_slice::<GlobalConfig>(&data[..GLOBAL_CONFIG_SIZE]).ok()
}

pub fn global_config_parser(
    account: &AccountPretty,
    metadata: EventMetadata,
) -> Option<Box<dyn UnifiedEvent>> {
    if account.data.len() < GLOBAL_CONFIG_SIZE + 8 {
        return None;
    }
    if let Some(config) = global_config_decode(&account.data[8..GLOBAL_CONFIG_SIZE + 8]) {
        Some(Box::new(PumpSwapGlobalConfigAccountEvent {
            metadata,
            pubkey: account.pubkey,
            executable: account.executable,
            lamports: account.lamports,
            owner: account.owner,
            rent_epoch: account.rent_epoch,
            global_config: config,
        }))
    } else {
        None
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, BorshDeserialize)]
pub struct Pool {
    pub pool_bump: u8,
    pub index: u16,
    pub creator: Pubkey,
    pub base_mint: Pubkey,
    pub quote_mint: Pubkey,
    pub lp_mint: Pubkey,
    pub pool_base_token_account: Pubkey,
    pub pool_quote_token_account: Pubkey,
    pub lp_supply: u64,
    pub coin_creator: Pubkey,
    pub is_mayhem_mode: bool,
    pub is_cashback: bool,
    pub virtual_quote_reserves: i128,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, BorshDeserialize)]
pub struct PoolLegacy237 {
    pub pool_bump: u8,
    pub index: u16,
    pub creator: Pubkey,
    pub base_mint: Pubkey,
    pub quote_mint: Pubkey,
    pub lp_mint: Pubkey,
    pub pool_base_token_account: Pubkey,
    pub pool_quote_token_account: Pubkey,
    pub lp_supply: u64,
    pub coin_creator: Pubkey,
    pub is_mayhem_mode: bool,
    pub is_cashback: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, BorshDeserialize)]
pub struct PoolLegacy {
    pub pool_bump: u8,
    pub index: u16,
    pub creator: Pubkey,
    pub base_mint: Pubkey,
    pub quote_mint: Pubkey,
    pub lp_mint: Pubkey,
    pub pool_base_token_account: Pubkey,
    pub pool_quote_token_account: Pubkey,
    pub lp_supply: u64,
    pub coin_creator: Pubkey,
}

pub const POOL_SIZE_NEW: usize = 1 + 2 + 32 * 6 + 8 + 32 + 1 + 1 + 16;
pub const POOL_SIZE: usize = 1 + 2 + 32 * 6 + 8 + 32 + 1 + 1;

pub fn pool_decode(data: &[u8]) -> Option<Pool> {
    if data.len() >= POOL_SIZE_NEW {
        borsh::from_slice::<Pool>(&data[..POOL_SIZE_NEW]).ok()
    } else if data.len() >= POOL_SIZE {
        if let Ok(legacy237) = borsh::from_slice::<PoolLegacy237>(&data[..POOL_SIZE]) {
            Some(Pool {
                pool_bump: legacy237.pool_bump,
                index: legacy237.index,
                creator: legacy237.creator,
                base_mint: legacy237.base_mint,
                quote_mint: legacy237.quote_mint,
                lp_mint: legacy237.lp_mint,
                pool_base_token_account: legacy237.pool_base_token_account,
                pool_quote_token_account: legacy237.pool_quote_token_account,
                lp_supply: legacy237.lp_supply,
                coin_creator: legacy237.coin_creator,
                is_mayhem_mode: legacy237.is_mayhem_mode,
                is_cashback: legacy237.is_cashback,
                virtual_quote_reserves: 0,
            })
        } else {
            None
        }
    } else if data.len() >= POOL_SIZE - 1 {
        if let Ok(legacy) = borsh::from_slice::<PoolLegacy>(&data[..POOL_SIZE - 1]) {
            Some(Pool {
                pool_bump: legacy.pool_bump,
                index: legacy.index,
                creator: legacy.creator,
                base_mint: legacy.base_mint,
                quote_mint: legacy.quote_mint,
                lp_mint: legacy.lp_mint,
                pool_base_token_account: legacy.pool_base_token_account,
                pool_quote_token_account: legacy.pool_quote_token_account,
                lp_supply: legacy.lp_supply,
                coin_creator: legacy.coin_creator,
                is_mayhem_mode: false,
                is_cashback: false,
                virtual_quote_reserves: 0,
            })
        } else {
            None
        }
    } else {
        None
    }
}

pub fn pool_parser(
    account: &AccountPretty,
    metadata: EventMetadata,
) -> Option<Box<dyn UnifiedEvent>> {
    if account.data.len() < POOL_SIZE + 8 - 1 {
        return None;
    }

    let decode_len = if account.data.len() >= POOL_SIZE_NEW + 8 { 
        POOL_SIZE_NEW 
    } else if account.data.len() >= POOL_SIZE + 8 {
        POOL_SIZE
    } else {
        POOL_SIZE - 1 
    };

    if let Some(pool) = pool_decode(&account.data[8..8 + decode_len]) {

        Some(Box::new(PumpSwapPoolAccountEvent {
            metadata,
            pubkey: account.pubkey,
            executable: account.executable,
            lamports: account.lamports,
            owner: account.owner,
            rent_epoch: account.rent_epoch,
            pool,
        }))
    } else {
        None
    }
}
