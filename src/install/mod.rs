mod discovery;
mod managed;
mod plan;
mod post_reset;
mod progress;

#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "linux")]
pub use linux::{manage, run, service};
