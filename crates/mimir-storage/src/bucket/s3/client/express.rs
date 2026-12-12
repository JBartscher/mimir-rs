//! Ported from github.com/minio/minio-go/v7/{create-session,endpoints,api}.go.

use super::*;

pub(super) const SERVICE: &str = "s3express";

pub(super) fn endpoint(region: &str, zonal: bool) -> Option<String> {
    // minio-go selects the first zonal endpoint from its pinned regional table.
    let zone = match region {
        "us-east-1" => "use1-az4",
        "us-east-2" => "use2-az1",
        "us-west-2" => "usw2-az1",
        "ap-south-1" => "aps1-az1",
        "ap-northeast-1" => "apne1-az1",
        "eu-west-1" => "euw1-az1",
        "eu-north-1" => "eun1-az1",
        _ => return None,
    };
    Some(format!(
        "s3express-{}.{region}.amazonaws.com",
        if zonal { zone } else { "control" }
    ))
}

fn parse_session(body: &[u8]) -> Result<Value, S3Error> {
    use quick_xml::events::Event;
    let err = || S3Error::Other("invalid CreateSessionResult".into());
    let mut reader = quick_xml::Reader::from_reader(body);
    let mut path = Vec::new();
    let mut creds = Value::default();
    loop {
        match reader.read_event().map_err(|_| err())? {
            Event::Start(e) => path.push(e.local_name().as_ref().to_vec()),
            Event::End(_) => {
                path.pop();
            }
            Event::Text(t)
                if path.len() == 3
                    && path[0] == b"CreateSessionResult"
                    && path[1] == b"Credentials" =>
            {
                let s = t.unescape().map_err(|_| err())?;
                match path[2].as_slice() {
                    b"AccessKeyId" => creds.access_key_id = s.into(),
                    b"SecretAccessKey" => creds.secret_access_key = s.into(),
                    b"SessionToken" => creds.session_token = s.into(),
                    b"Expiration" => creds.expiration = Some(s.parse().map_err(|_| err())?),
                    _ => {}
                }
            }
            Event::Eof => break,
            _ => {}
        }
    }
    if !path.is_empty()
        || creds.access_key_id.is_empty()
        || creds.secret_access_key.is_empty()
        || creds.session_token.is_empty()
        || creds.expiration.is_none()
    {
        return Err(err());
    }
    Ok(creds)
}

impl Client {
    pub(super) async fn express_session(&self, bucket: &str) -> Result<Value, S3Error> {
        let mut cache = self.sessions.lock().await;
        if let Some(v) = cache.get(bucket) {
            if v.expiration
                .is_some_and(|t| t > Utc::now() + chrono::Duration::seconds(10))
            {
                return Ok(v.clone());
            }
        }
        let base = self.credentials.get().await.map_err(S3Error::Other)?;
        if base.signer_type == SignerType::Anonymous
            || base.access_key_id.is_empty()
            || base.secret_access_key.is_empty()
        {
            return Err(S3Error::Other(
                "Only signature v4 is supported for CreateSession() API".into(),
            ));
        }
        let (host, path) = if self.is_virtual_host_style_request(bucket) {
            let host = endpoint(&self.region, true).ok_or_else(|| {
                S3Error::Other(format!("unknown S3 Express region {:?}", self.region))
            })?;
            (format!("{bucket}.{host}"), "/".into())
        } else {
            (self.endpoint.host.clone(), format!("/{bucket}/"))
        };
        let mut req = SignableRequest {
            method: "GET",
            host,
            path,
            query: vec![("session".into(), String::new())],
            headers: HeaderMap::new(),
        };
        req.headers
            .insert("user-agent", header_value(&self.user_agent));
        req.set_header(
            "X-Amz-Content-Sha256",
            if self.secure {
                signer::UNSIGNED_PAYLOAD
            } else {
                signer::EMPTY_SHA256_HEX
            },
        )
        .map_err(S3Error::Other)?;
        req.set_header("x-amz-create-session-mode", "ReadWrite")
            .map_err(S3Error::Other)?;
        signer::sign_v4(
            &mut req,
            &base.access_key_id,
            &base.secret_access_key,
            &base.session_token,
            &self.region,
            SERVICE,
            Utc::now(),
        )
        .map_err(S3Error::Other)?;
        let resp = self
            .send(&req, None, None)
            .await
            .map_err(|e| S3Error::Request(e.message))?;
        if resp.status != 200 {
            return Err(S3Error::Response(Box::new(
                http_resp_to_error_response(resp.status, &resp.headers, &resp.body, bucket, "")
                    .unwrap_or_default(),
            )));
        }
        let v = parse_session(&resp.body)?;
        cache.insert(bucket.into(), v.clone());
        Ok(v)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn directory_objects_use_zonal_address_and_cached_session_credentials() {
        let name = "metrics--use1-az4--x-s3";
        let config = mimir_config::S3Config {
            endpoint: "s3express-control.us-east-1.amazonaws.com".into(),
            region: "us-east-1".into(),
            bucket_name: name.into(),
            bucket_lookup_type: S3BucketLookupType::VirtualHost,
            access_key_id: "base".into(),
            secret_access_key: "base-secret".into(),
            ..Default::default()
        };
        let b = crate::bucket::s3::S3Bucket::new(&config, "test").unwrap();
        let v = parse_session(br#"<CreateSessionResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Credentials><AccessKeyId>session-ak</AccessKeyId><SecretAccessKey>secret</SecretAccessKey><SessionToken>session-token</SessionToken><Expiration>2099-01-01T00:00:00Z</Expiration></Credentials></CreateSessionResult>"#).unwrap();
        b.client.sessions.lock().await.insert(name.into(), v);
        let (req, _, _) = b
            .client
            .new_request("GET", &RequestMetadata::new(name, "key"))
            .await
            .unwrap();
        assert_eq!(
            req.host,
            "metrics--use1-az4--x-s3.s3express-use1-az4.us-east-1.amazonaws.com"
        );
        assert_eq!(req.path, "/key");
        assert_eq!(req.header("x-amz-s3session-token"), Some("session-token"));
        assert!(req.header("x-amz-security-token").is_none());
        assert!(!dump_request("GET", "/key", &req.headers).contains("session-token\n"));
        let auth = req.header("authorization").unwrap();
        assert!(auth.contains("Credential=session-ak/"));
        assert!(auth.contains("/us-east-1/s3express/aws4_request"));
    }
}
