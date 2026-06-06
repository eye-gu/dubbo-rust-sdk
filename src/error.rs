use std::fmt::Display;
use std::io;
use tokio::sync::mpsc::error::SendError;

#[derive(Debug)]
pub enum AppErrorType {
    Unknown,
    Io,
    SendError,
    HttpError,
    SerdeError
}


#[derive(Debug)]
pub struct AppError {
    /// 错误信息
    pub message: String,
    /// 错误原因（上一级的错误）
    pub cause: Option<Box<AppError>>,
    /// 错误类型
    pub error_type: AppErrorType,
}

impl std::error::Error for AppError {}

impl Display for AppError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}", self)
    }
}

impl From<io::Error> for AppError {
    fn from(err: io::Error) -> Self {
        Self::from_str(err.to_string(), AppErrorType::Io)
    }
}

impl<T> From<SendError<T>> for AppError {
    fn from(err: SendError<T>) -> Self {
        Self::from_str(err.to_string(), AppErrorType::SendError)
    }
}

impl From<reqwest::Error> for AppError {
    fn from(err: reqwest::Error) -> Self {
        Self::from_str(err.to_string(), AppErrorType::HttpError)
    }
}

impl From<serde_json::Error> for AppError {
    fn from(err: serde_json::Error) -> Self {
        Self::from_str(err.to_string(), AppErrorType::SerdeError)
    }
}

impl AppError {
    /// 错误代码
    // fn code(&self) -> i32 {
    //     match self.error_type {
    //         AppErrorType::Unknown => 0,
    //         AppErrorType::HttpError => 1,
    //         AppErrorType::Io => 2,
    //         AppErrorType::SendError => 3,
    //         AppErrorType::SerdeError => 4,
    //     }
    // }
    /// 从上级错误中创建应用错误
    pub fn from_err(msg: String, err: AppError, error_type: AppErrorType) -> Self {
        Self {
            message: msg,
            cause: Some(Box::new(err)),
            error_type,
        }
    }
    /// 从字符串创建应用错误
    pub fn from_str(msg: String, error_type: AppErrorType) -> Self {
        Self {
            message: msg,
            cause: None,
            error_type,
        }
    }
}