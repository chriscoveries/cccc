use axum::extract::{ConnectInfo, Request};
use axum::http::{Method, header};
use std::net::{IpAddr, SocketAddr};

use crate::AppState;

pub(crate) fn allowed(state: &AppState, request: &Request) -> bool {
    let peer_is_loopback = request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .is_some_and(|peer| peer.0.ip().is_loopback());
    allowed_with_proxy(
        request,
        crate::request_origin::proxy_headers_trusted(state),
        peer_is_loopback,
    )
}

fn allowed_with_proxy(request: &Request, trust_proxy: bool, peer_is_loopback: bool) -> bool {
    if !peer_is_loopback || forwarded_client_is_remote(request.headers()) {
        return false;
    }
    let headers = request.headers();
    let Some(served_origin) = crate::request_origin::served_origin_with_proxy(headers, trust_proxy)
    else {
        return false;
    };
    if !crate::request_origin::origin_is_loopback(&served_origin) {
        return false;
    }
    let websocket = headers
        .get(header::UPGRADE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.eq_ignore_ascii_case("websocket"));
    // CORS can make reads visible to other sites. A loopback network peer is
    // not sufficient proof that the initiating browser page is local.
    if matches!(request.method(), &Method::GET | &Method::HEAD)
        && !websocket
        && !headers.contains_key(header::ORIGIN)
        && !headers.contains_key(header::REFERER)
    {
        return true;
    }
    crate::request_origin::source_origin(headers).is_some_and(|source| {
        source == served_origin && crate::request_origin::origin_is_loopback(&source)
    })
}

/// A write from a program on this computer that is not a browser: it sends neither Origin nor
/// Referer. It is refused like any unproven caller; this only picks the words of the refusal.
pub(crate) fn loopback_script_write(state: &AppState, request: &Request) -> bool {
    let headers = request.headers();
    request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .is_some_and(|peer| peer.0.ip().is_loopback())
        && !forwarded_client_is_remote(headers)
        && !matches!(request.method(), &Method::GET | &Method::HEAD)
        && !headers.contains_key(header::ORIGIN)
        && !headers.contains_key(header::REFERER)
        && crate::request_origin::served_origin_with_proxy(
            headers,
            crate::request_origin::proxy_headers_trusted(state),
        )
        .is_some_and(|origin| crate::request_origin::origin_is_loopback(&origin))
}

fn forwarded_client_is_remote(headers: &axum::http::HeaderMap) -> bool {
    for name in ["cf-connecting-ip", "x-real-ip", "x-forwarded-for"] {
        for raw in headers.get_all(name) {
            let Ok(value) = raw.to_str() else {
                return true;
            };
            for item in value.split(',') {
                let item = item.trim();
                if !item.is_empty() && !forwarded_address_is_loopback(item) {
                    return true;
                }
            }
        }
    }
    for raw in headers.get_all("forwarded") {
        let Ok(value) = raw.to_str() else {
            return true;
        };
        for element in value.split(',') {
            for part in element.split(';') {
                let Some((key, raw_value)) = part.split_once('=') else {
                    continue;
                };
                if key.trim().eq_ignore_ascii_case("for")
                    && !forwarded_address_is_loopback(raw_value)
                {
                    return true;
                }
            }
        }
    }
    false
}

fn forwarded_address_is_loopback(value: &str) -> bool {
    let value = value.trim();
    let value = value
        .strip_prefix('"')
        .and_then(|value| value.strip_suffix('"'))
        .unwrap_or(value)
        .trim();
    value
        .parse::<IpAddr>()
        .ok()
        .or_else(|| value.parse::<SocketAddr>().ok().map(|address| address.ip()))
        .or_else(|| {
            value
                .strip_prefix('[')
                .and_then(|value| value.strip_suffix(']'))
                .and_then(|address| address.parse::<IpAddr>().ok())
        })
        .is_some_and(|address| address.is_loopback())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;

    #[test]
    fn local_access_requires_both_a_loopback_peer_and_served_origin() {
        let local = Request::builder()
            .uri("/api/v1/groups")
            .header(header::HOST, "127.0.0.1:8848")
            .body(Body::empty())
            .expect("request");
        assert!(allowed_with_proxy(&local, false, true));
        assert!(!allowed_with_proxy(&local, false, false));

        let public = Request::builder()
            .uri("/api/v1/groups")
            .header(header::HOST, "cccc.example")
            .body(Body::empty())
            .expect("request");
        assert!(!allowed_with_proxy(&public, false, true));
    }

    #[test]
    fn local_writes_and_websockets_require_a_same_origin_loopback_source() {
        for upgrade in [None, Some("websocket")] {
            let mut request = Request::builder()
                .method(if upgrade.is_some() {
                    Method::GET
                } else {
                    Method::POST
                })
                .uri("/api/v1/groups")
                .header(header::HOST, "localhost:8848");
            if let Some(upgrade) = upgrade {
                request = request.header(header::UPGRADE, upgrade);
            }
            let missing_origin = request.body(Body::empty()).expect("request");
            assert!(!allowed_with_proxy(&missing_origin, false, true));
        }

        let local_write = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/groups")
            .header(header::HOST, "localhost:8848")
            .header(header::ORIGIN, "http://localhost:8848")
            .body(Body::empty())
            .expect("request");
        assert!(allowed_with_proxy(&local_write, false, true));
    }

    #[test]
    fn only_a_loopback_write_without_browser_headers_reads_as_a_script() {
        let request = |method: Method, origin: Option<&str>| {
            let mut builder = Request::builder()
                .method(method)
                .uri("/api/v1/groups")
                .header(header::HOST, "127.0.0.1:8848");
            if let Some(origin) = origin {
                builder = builder.header(header::ORIGIN, origin);
            }
            let mut request = builder.body(Body::empty()).expect("request");
            request
                .extensions_mut()
                .insert(ConnectInfo(SocketAddr::from(([127, 0, 0, 1], 50000))));
            request
        };
        let temp = tempfile::tempdir().expect("tempdir");
        let state = crate::test_state(
            cccc_core::HomeLayout::from_path(temp.path().join("home")).expect("home"),
        );
        assert!(loopback_script_write(&state, &request(Method::POST, None)));
        assert!(!loopback_script_write(&state, &request(Method::GET, None)));
        assert!(!loopback_script_write(
            &state,
            &request(Method::POST, Some("https://evil.example"))
        ));
    }

    #[test]
    fn proxy_client_headers_must_all_describe_loopback_sources() {
        for (name, value) in [
            ("x-forwarded-for", "203.0.113.10"),
            (
                "forwarded",
                "for=203.0.113.10;proto=http;host=127.0.0.1:8848",
            ),
        ] {
            let request = Request::builder()
                .uri("/api/v1/groups")
                .header(header::HOST, "127.0.0.1:8848")
                .header(name, value)
                .body(Body::empty())
                .expect("request");
            assert!(!allowed_with_proxy(&request, true, true), "{name}");
        }
    }

    #[test]
    fn multi_hop_and_repeated_proxy_headers_cannot_hide_a_remote_client() {
        for (name, value) in [
            ("x-forwarded-for", "127.0.0.1, 203.0.113.10"),
            (
                "forwarded",
                "for=127.0.0.1;proto=http, for=203.0.113.10;proto=https",
            ),
            (
                "forwarded",
                "for=\"[::1]:4711\", for=\"[2001:db8::1]:4711\"",
            ),
            ("forwarded", "for=\"127.0.0.1, 203.0.113.10\""),
            ("forwarded", "for=\"[::1]junk\""),
        ] {
            let request = Request::builder()
                .uri("/api/v1/groups")
                .header(header::HOST, "127.0.0.1:8848")
                .header(name, value)
                .body(Body::empty())
                .expect("request");
            assert!(!allowed_with_proxy(&request, true, true), "{name}: {value}");
        }

        for (name, first, second) in [
            ("x-forwarded-for", "127.0.0.1", "203.0.113.10"),
            ("forwarded", "for=127.0.0.1", "for=203.0.113.10"),
        ] {
            let request = Request::builder()
                .uri("/api/v1/groups")
                .header(header::HOST, "127.0.0.1:8848")
                .header(name, first)
                .header(name, second)
                .body(Body::empty())
                .expect("request");
            assert!(!allowed_with_proxy(&request, true, true), "{name}");
        }

        let non_utf8 = Request::builder()
                .uri("/api/v1/groups")
            .header(header::HOST, "127.0.0.1:8848")
            .header(
                "x-forwarded-for",
                axum::http::HeaderValue::from_bytes(&[0xff]).expect("header value"),
            )
            .body(Body::empty())
            .expect("request");
        assert!(!allowed_with_proxy(&non_utf8, true, true));

        let loopback_chain = Request::builder()
            .uri("/api/v1/groups")
            .header(header::HOST, "127.0.0.1:8848")
            .header("x-forwarded-for", "127.0.0.1, ::1")
            .header("forwarded", "for=127.0.0.1, for=\"[::1]:4711\", for=\"[::1]\"")
            .body(Body::empty())
            .expect("request");
        assert!(allowed_with_proxy(&loopback_chain, true, true));
    }
}
