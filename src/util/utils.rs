use std::str::FromStr;

pub fn opt_parse<T:FromStr>(option:Option<&String>, default:T) -> T {
    return match option {
        Some(s) => {
            match s.parse() {
                Ok(t) => t,
                Err(_) => default,
            }
        },
        None => default
    };
}