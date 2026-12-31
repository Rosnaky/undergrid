use tonic::{Request, Status, metadata::AsciiMetadataValue, service::Interceptor};

const HEADER: &str = "x-undergrid-token";
const MIN_TOKEN_LENGTH: usize = 32;

/// Secret shared by all nodes and the CLI
#[derive(Clone)]
pub struct Token(AsciiMetadataValue);

impl Token {
    pub fn new(token: &str) -> Result<Self, String> {
        let token = token.trim();
        if token.len() < MIN_TOKEN_LENGTH {
            return Err(format!(
                "The token needs at least {} characters",
                MIN_TOKEN_LENGTH
            ));
        }
        let mut value = AsciiMetadataValue::try_from(token)
            .map_err(|_| "The token must be plain text".to_string())?;
        value.set_sensitive(true);
        Ok(Self(value))
    }

    /// Reads ~/.undergrid/token
    pub fn load() -> Result<Self, String> {
        let path = std::env::home_dir()
            .ok_or("HOME directory not found")?
            .join(".undergrid")
            .join("token");
        let token = std::fs::read_to_string(&path).map_err(|e| {
            format!(
                "Could not read the cluster token {}: {}. See 'Adding a machine' in the README",
                path.display(),
                e
            )
        })?;
        Self::new(&token)
    }

    pub(crate) fn as_bytes(&self) -> &[u8] {
        self.0.as_encoded_bytes()
    }
}

/// Adds the token to outgoing requests
#[derive(Clone)]
pub struct AddToken(pub Token);

impl Interceptor for AddToken {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        request.metadata_mut().insert(HEADER, self.0.0.clone());
        Ok(request)
    }
}

/// Rejects incoming requests without the token
#[derive(Clone)]
pub struct CheckToken(pub Token);

impl Interceptor for CheckToken {
    fn call(&mut self, request: Request<()>) -> Result<Request<()>, Status> {
        let expected = self.0.0.as_encoded_bytes();
        let valid = request.metadata().get(HEADER).is_some_and(|token| {
            let token = token.as_encoded_bytes();
            // Constant time comparison
            token.len() == expected.len()
                && token
                    .iter()
                    .zip(expected)
                    .fold(0, |diff, (a, b)| diff | (a ^ b))
                    == 0
        });
        if valid {
            Ok(request)
        } else {
            Err(Status::unauthenticated("Wrong or missing cluster token"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn token(c: &str) -> Token {
        Token::new(&c.repeat(32)).unwrap()
    }

    #[test]
    fn only_the_same_token_is_accepted() {
        let mut check = CheckToken(token("a"));
        let same = AddToken(token("a")).call(Request::new(())).unwrap();
        let other = AddToken(token("b")).call(Request::new(())).unwrap();

        assert!(check.call(same).is_ok());
        assert!(check.call(other).is_err());
        assert!(check.call(Request::new(())).is_err());
    }

    #[test]
    fn short_tokens_are_rejected() {
        assert!(Token::new("").is_err());
        assert!(Token::new(&format!("short{}", " ".repeat(40))).is_err());
        assert!(Token::new(&format!("{}\n", "a".repeat(32))).is_ok());
    }
}
