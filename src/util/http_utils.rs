use serde_json::Value;
use crate::Result;


pub async fn get_json(uri:&str) -> Result<Value> {
    let result = reqwest::get(uri).await?
        .json::<Value>().await?;
    return Ok(result);
}