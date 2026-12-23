// Library module for fls
// This exposes the public API for integration tests and potential library usage

pub mod fls;

// Re-export the main public API
pub use fls::{
    default_xz_memlimit_mb, flash_from, flash_from_oci, BlockFlashOptions, FlashOptions,
    OciOptions, DEFAULT_CONNECTIONS, DEFAULT_MAX_RETRIES, DEFAULT_RETRY_DELAY_SECS,
};
