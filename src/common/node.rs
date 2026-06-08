use super::url::Url;

pub trait Node: Send + Sync {
    fn get_url(&self) -> &Url;
    fn is_available(&self) -> bool;
    fn destroy(&self);
}
