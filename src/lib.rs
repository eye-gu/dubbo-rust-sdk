pub mod dubbo;
pub mod util;
pub mod error;

pub type Result<T> = std::result::Result<T, error::AppError>;
