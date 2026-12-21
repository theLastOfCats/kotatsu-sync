use std::{
    env, io,
    net::{IpAddr, Ipv4Addr},
};
use url::Url;

#[derive(Clone)]
pub struct SmtpConfig {
    pub host: String,
    pub port: u16,
    pub username: String,
    pub password: String,
    pub from: String,
}

#[derive(Clone)]
pub enum MailConfig {
    Console,
    Smtp(SmtpConfig),
}

pub struct Config {
    pub port: u16,
    pub bind_address: IpAddr,
    pub trusted_proxy_ip: Option<IpAddr>,
    pub jwt_secret: String,
    pub base_url: String,
    pub allow_new_register: bool,
    pub api_rate_limit: usize,
    pub auth_rate_limit: usize,
    pub forgot_rate_limit: usize,
    pub reset_rate_limit: usize,
    pub password_concurrency: usize,
    pub mail: MailConfig,
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

fn positive(
    get: &dyn Fn(&str) -> Result<String, env::VarError>,
    name: &str,
    default: usize,
) -> Result<usize, io::Error> {
    let value = match get(name) {
        Ok(value) => value
            .parse::<usize>()
            .map_err(|_| invalid(&format!("invalid {name}")))?,
        Err(env::VarError::NotPresent) => default,
        Err(_) => return Err(invalid(&format!("invalid {name}"))),
    };
    if value == 0 {
        return Err(invalid(&format!("{name} must be positive")));
    }
    Ok(value)
}

impl Config {
    pub fn from_env() -> Result<Self, io::Error> {
        Self::from_getter(&|name: &str| env::var(name))
    }

    fn from_getter(get: &dyn Fn(&str) -> Result<String, env::VarError>) -> Result<Self, io::Error> {
        let port: u16 = match get("PORT") {
            Ok(value) => value.parse().map_err(|_| invalid("invalid PORT"))?,
            Err(env::VarError::NotPresent) => 8080,
            Err(_) => return Err(invalid("invalid PORT")),
        };
        if port == 0 {
            return Err(invalid("PORT must not be 0"));
        }
        let bind_address = match get("BIND_ADDRESS") {
            Ok(value) => value.parse().map_err(|_| invalid("invalid BIND_ADDRESS"))?,
            Err(env::VarError::NotPresent) => IpAddr::V4(Ipv4Addr::LOCALHOST),
            Err(_) => return Err(invalid("invalid BIND_ADDRESS")),
        };
        let trusted_proxy_ip = match get("TRUSTED_PROXY_IP") {
            Ok(value) => Some(crate::canonical_ip(
                value
                    .parse()
                    .map_err(|_| invalid("invalid TRUSTED_PROXY_IP"))?,
            )),
            Err(env::VarError::NotPresent) => None,
            Err(_) => return Err(invalid("invalid TRUSTED_PROXY_IP")),
        };
        let jwt_secret = get("JWT_SECRET").map_err(|_| invalid("JWT_SECRET is required"))?;
        if jwt_secret.len() < 32 {
            return Err(invalid("JWT_SECRET must be at least 32 bytes"));
        }
        let base_url = match get("BASE_URL") {
            Ok(value) => {
                let url = Url::parse(&value).map_err(|_| invalid("invalid BASE_URL"))?;
                if !matches!(url.scheme(), "http" | "https")
                    || url.host().is_none()
                    || !url.username().is_empty()
                    || url.password().is_some()
                    || url.query().is_some()
                    || url.fragment().is_some()
                {
                    return Err(invalid("invalid BASE_URL"));
                }
                url.as_str().trim_end_matches('/').to_owned()
            }
            Err(env::VarError::NotPresent) => format!("http://127.0.0.1:{port}"),
            Err(_) => return Err(invalid("invalid BASE_URL")),
        };
        let allow_new_register = match get("ALLOW_NEW_REGISTER").as_deref() {
            Ok("true") => true,
            Ok("false") => false,
            Err(env::VarError::NotPresent) => true,
            _ => return Err(invalid("ALLOW_NEW_REGISTER must be true or false")),
        };
        let api_rate_limit = positive(get, "RATE_LIMIT_API_PER_SECOND", 200)?;
        let auth_rate_limit = positive(get, "RATE_LIMIT_AUTH_PER_MINUTE", 5)?;
        let forgot_rate_limit = positive(get, "RATE_LIMIT_FORGOT_PER_10_MINUTES", 5)?;
        let reset_rate_limit = positive(get, "RATE_LIMIT_RESET_PER_10_MINUTES", 5)?;
        let password_concurrency = positive(get, "RATE_LIMIT_PASSWORD_CONCURRENCY", 2)?;
        if password_concurrency > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(invalid("RATE_LIMIT_PASSWORD_CONCURRENCY is too large"));
        }
        let mail_provider = match get("MAIL_PROVIDER") {
            Ok(value) => value,
            Err(env::VarError::NotPresent) => "console".to_owned(),
            Err(_) => return Err(invalid("invalid MAIL_PROVIDER")),
        };
        let mail = match mail_provider.as_str() {
            "console" => MailConfig::Console,
            "smtp" => {
                let host = get("SMTP_HOST").map_err(|_| invalid("SMTP_HOST is required"))?;
                let from = get("SMTP_FROM").map_err(|_| invalid("SMTP_FROM is required"))?;
                if host.is_empty() || from.is_empty() {
                    return Err(invalid("SMTP_HOST and SMTP_FROM must not be empty"));
                }
                let port: u16 = match get("SMTP_PORT") {
                    Ok(value) => value.parse().map_err(|_| invalid("invalid SMTP_PORT"))?,
                    Err(env::VarError::NotPresent) => 25,
                    Err(_) => return Err(invalid("invalid SMTP_PORT")),
                };
                if port == 0 {
                    return Err(invalid("SMTP_PORT must not be 0"));
                }
                let credential = |name: &str| match get(name) {
                    Ok(value) => Ok(value),
                    Err(env::VarError::NotPresent) => Ok(String::new()),
                    Err(_) => Err(invalid("invalid SMTP credentials encoding")),
                };
                MailConfig::Smtp(SmtpConfig {
                    host,
                    port,
                    username: credential("SMTP_USERNAME")?,
                    password: credential("SMTP_PASSWORD")?,
                    from,
                })
            }
            _ => return Err(invalid("MAIL_PROVIDER must be console or smtp")),
        };
        Ok(Self {
            port,
            bind_address,
            trusted_proxy_ip,
            jwt_secret,
            base_url,
            allow_new_register,
            api_rate_limit,
            auth_rate_limit,
            forgot_rate_limit,
            reset_rate_limit,
            password_concurrency,
            mail,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn build(secret: Option<&str>, base_url: Option<&str>) -> Result<Config, io::Error> {
        let mut vars: Vec<(&str, &str)> = vec![
            ("PORT", "8080"),
            ("ALLOW_NEW_REGISTER", "true"),
            ("MAIL_PROVIDER", "console"),
            ("RATE_LIMIT_API_PER_SECOND", "200"),
            ("RATE_LIMIT_AUTH_PER_MINUTE", "5"),
            ("RATE_LIMIT_FORGOT_PER_10_MINUTES", "5"),
            ("RATE_LIMIT_RESET_PER_10_MINUTES", "5"),
            ("RATE_LIMIT_PASSWORD_CONCURRENCY", "2"),
        ];
        if let Some(secret) = secret {
            vars.push(("JWT_SECRET", secret));
        }
        if let Some(base_url) = base_url {
            vars.push(("BASE_URL", base_url));
        }
        let vars: HashMap<String, String> = vars
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value.to_owned()))
            .collect();
        Config::from_getter(&move |name: &str| {
            vars.get(name).cloned().ok_or(env::VarError::NotPresent)
        })
    }

    #[test]
    fn validates_secret_and_base_url_without_process_env() {
        let long_secret = "s".repeat(64);
        assert!(build(None, None).is_err(), "missing JWT_SECRET must fail");
        assert!(
            build(Some("short"), None).is_err(),
            "short JWT secret must fail"
        );
        assert!(
            build(Some(&long_secret), Some("example.org")).is_err(),
            "scheme-less BASE_URL must fail"
        );
        assert!(
            build(Some(&long_secret), Some("ftp://example.org")).is_err(),
            "ftp BASE_URL must fail"
        );

        let config =
            build(Some(&long_secret), Some("https://sync.example.org///")).expect("valid env");
        assert_eq!(config.base_url, "https://sync.example.org");

        let config = build(Some(&long_secret), Some(" https://sync.example.org "))
            .expect("whitespace around BASE_URL");
        assert_eq!(config.base_url, "https://sync.example.org");
        assert!(
            build(Some(&long_secret), Some("https://:pass@example.org")).is_err(),
            "password in BASE_URL must fail"
        );

        let config = build(Some(&long_secret), None).expect("valid env without BASE_URL");
        assert_eq!(config.base_url, "http://127.0.0.1:8080");
    }
}
