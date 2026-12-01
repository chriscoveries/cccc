//! A finite registration exchange with a managed session's actual owner.
//! It does not pass through or start the collaboration daemon.

use cccc_core::HomeLayout;
use cccc_core::owned_mcp::{Binding, ManagedAuthorization, Registration};
#[cfg(unix)]
use cccc_core::owned_mcp::{REGISTRATION_API, RegistrationRequest, RegistrationResponse};
use std::io;

#[cfg(unix)]
const MAX_RESPONSE_BYTES: u64 = 64 * 1024;

/// Registration is idempotent for this process/binding; a partially exchanged
/// request is not retried here. The deadline includes connect, send and reply.
#[cfg(unix)]
pub async fn register(
    home: &HomeLayout,
    binding: &Binding,
    report: &Registration,
) -> io::Result<()> {
    use std::time::Duration;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::net::UnixStream;

    report.validate()?;
    if report.instance != binding.instance || report.launch_id != binding.launch_id {
        return Err(invalid("MCP registration does not match its owned binding"));
    }
    let exchange = async {
        let socket = cccc_core::unix_socket_path::SocketPath::new(&binding.socket(home)?)?;
        let mut stream = UnixStream::connect(&socket.path).await?;
        drop(socket);
        let mut request = serde_json::to_vec(&RegistrationRequest::McpRegister {
            report: report.clone(),
        })
        .map_err(invalid)?;
        request.push(b'\n');
        stream.write_all(&request).await?;
        let mut frame = Vec::new();
        BufReader::new(stream)
            .take(MAX_RESPONSE_BYTES + 1)
            .read_until(b'\n', &mut frame)
            .await?;
        if frame.len() as u64 > MAX_RESPONSE_BYTES || frame.last() != Some(&b'\n') {
            return Err(invalid(
                "session owner registration response is incomplete or too large",
            ));
        }
        match serde_json::from_slice::<RegistrationResponse>(&frame).map_err(invalid)? {
            RegistrationResponse::McpRegistered {
                registration,
                instance,
                launch_id,
            } if registration == REGISTRATION_API
                && instance == binding.instance
                && launch_id == binding.launch_id =>
            {
                Ok(())
            }
            RegistrationResponse::McpRegistered { .. } => {
                Err(invalid("session owner confirmed another MCP binding"))
            }
            RegistrationResponse::Failed { error } => Err(io::Error::other(format!(
                "{}: {}",
                error.code, error.message
            ))),
            RegistrationResponse::McpAuthorized { .. } => Err(invalid(
                "session owner returned authorization instead of registration",
            )),
            RegistrationResponse::McpPeerClassified { .. } => Err(invalid(
                "session owner returned peer classification instead of registration",
            )),
        }
    };
    tokio::time::timeout(Duration::from_secs(3), exchange)
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                "session owner registration timed out",
            )
        })?
}

/// Confirm the current MCP process against its active session-owner launch.
/// The returned identity is supplied by the owner registry; the binding file
/// only locates that owner and launch.
#[cfg(unix)]
pub async fn authorize(
    home: &HomeLayout,
    binding: &Binding,
) -> io::Result<Option<ManagedAuthorization>> {
    use std::os::unix::fs::FileTypeExt;
    use std::time::Duration;
    use tokio::io::{AsyncWriteExt, BufReader};
    use tokio::net::UnixStream;

    let exchange = async {
        binding.validate()?;
        let socket_path = binding.socket(home)?;
        let owner_directory = socket_path
            .parent()
            .ok_or_else(|| invalid("session owner socket path is invalid"))?;
        let address_path = owner_directory.join("address.json");
        let address_metadata = std::fs::symlink_metadata(&address_path)
            .map_err(|_| invalid("session owner address is unavailable"))?;
        if !address_metadata.file_type().is_file() {
            return Err(invalid("session owner address is invalid"));
        }
        let address: serde_json::Value = serde_json::from_slice(
            &std::fs::read(&address_path)
                .map_err(|_| invalid("session owner address is unavailable"))?,
        )
        .map_err(|_| invalid("session owner address is invalid"))?;
        let owner_id = address
            .get("owner_id")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| invalid("session owner address is invalid"))?;
        let instance = address
            .get("instance")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| invalid("session owner address is invalid"))?;
        let pid = address
            .get("pid")
            .and_then(serde_json::Value::as_u64)
            .and_then(|pid| u32::try_from(pid).ok())
            .filter(|pid| *pid > 1)
            .ok_or_else(|| invalid("session owner address is invalid"))?;
        if owner_id != binding.owner_id
            || instance != binding.instance
            || !uuid::Uuid::parse_str(instance)
                .is_ok_and(|id| !id.is_nil() && id.simple().to_string() == instance)
            || address.get("contract").and_then(serde_json::Value::as_u64) != Some(1)
            || address.get("socket").and_then(serde_json::Value::as_str)
                != Some(socket_path.to_string_lossy().as_ref())
        {
            return Err(invalid("session owner address does not match the binding"));
        }
        let socket_metadata = std::fs::symlink_metadata(&socket_path)
            .map_err(|_| invalid("session owner socket is unavailable"))?;
        if !socket_metadata.file_type().is_socket() {
            return Err(invalid("session owner socket is invalid"));
        }
        let owner_native = cccc_core::local_sessions::NativeHost::capture(pid)
            .map_err(|_| invalid("session owner process identity is unavailable"))?;
        let socket = cccc_core::unix_socket_path::SocketPath::new(&socket_path)?;
        let stream = UnixStream::connect(&socket.path).await?;
        drop(socket);
        let peer_pid = stream
            .peer_cred()?
            .pid()
            .and_then(|pid| u32::try_from(pid).ok());
        if peer_pid != Some(pid) {
            return Err(invalid("session owner socket peer identity changed"));
        }
        let mut stream = BufReader::new(stream);
        let mut hello =
            serde_json::to_vec(&serde_json::json!({"op":"hello","contract":1})).map_err(invalid)?;
        hello.push(b'\n');
        stream.get_mut().write_all(&hello).await?;
        let hello = read_owner_frame(&mut stream).await?;
        if hello["result"] != "hello"
            || hello["contract"] != 1
            || hello["instance"] != binding.instance
            || hello["pid"] != pid
        {
            return Err(invalid("session owner identity or contract changed"));
        }
        if !owner_native.alive() {
            return Err(invalid("session owner process identity changed"));
        }
        let authorization_api = match hello.get("mcp_authorization") {
            None => 0,
            Some(value) => value
                .as_u64()
                .and_then(|value| u32::try_from(value).ok())
                .ok_or_else(|| invalid("session owner authorization capability is invalid"))?,
        };
        if authorization_api == 0 {
            return Ok(None);
        }
        if authorization_api != 1 {
            return Err(invalid(
                "session owner authorization capability is unsupported",
            ));
        }
        let mut request = serde_json::to_vec(&RegistrationRequest::McpAuthorize {
            instance: binding.instance.clone(),
            launch_id: binding.launch_id.clone(),
        })
        .map_err(invalid)?;
        request.push(b'\n');
        stream.get_mut().write_all(&request).await?;
        let response = read_owner_frame(&mut stream).await?;
        match serde_json::from_value::<RegistrationResponse>(response).map_err(invalid)? {
            RegistrationResponse::McpAuthorized {
                registration,
                instance,
                launch_id,
                authorization,
            } if registration == REGISTRATION_API
                && instance == binding.instance
                && launch_id == binding.launch_id =>
            {
                Ok(Some(authorization))
            }
            RegistrationResponse::McpAuthorized { .. } => {
                Err(invalid("session owner authorized another MCP binding"))
            }
            RegistrationResponse::Failed { error } => Err(io::Error::other(format!(
                "{}: {}",
                error.code, error.message
            ))),
            RegistrationResponse::McpRegistered { .. } => Err(invalid(
                "session owner returned registration instead of authorization",
            )),
            RegistrationResponse::McpPeerClassified { .. } => Err(invalid(
                "session owner returned peer classification instead of authorization",
            )),
        }
    };
    tokio::time::timeout(Duration::from_secs(3), exchange)
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                "session owner authorization timed out",
            )
        })?
}

/// Classify an unbound MCP peer against live case Actor PTYs. This can only
/// refuse an Actor process that lost its binding; case authority still comes
/// from the normal owner-issued binding exchange.
#[cfg(unix)]
pub async fn case_peer_requires_binding(home: &HomeLayout) -> io::Result<bool> {
    use std::os::unix::fs::FileTypeExt;
    use std::time::Duration;
    use tokio::io::{AsyncWriteExt, BufReader};
    use tokio::net::UnixStream;

    let owners = home.daemon_dir().join("session-owners");
    let entries = match std::fs::read_dir(&owners) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(_) => return Err(invalid("session owner discovery is unavailable")),
    };
    let mut matched = false;
    for entry in entries {
        let entry = entry.map_err(|_| invalid("session owner discovery is unavailable"))?;
        if !entry
            .file_type()
            .map_err(|_| invalid("session owner discovery is unavailable"))?
            .is_dir()
        {
            continue;
        }
        let directory = entry.path();
        let name = entry.file_name().to_string_lossy().into_owned();
        let owner_id = match uuid::Uuid::parse_str(&name) {
            Ok(id) if !id.is_nil() && id.simple().to_string() == name => name,
            _ => continue,
        };
        let address_path = directory.join("address.json");
        match std::fs::symlink_metadata(&address_path) {
            Ok(metadata) if metadata.file_type().is_file() => {}
            Ok(_) => {
                return Err(invalid(
                    "session owner discovery record is not a regular file",
                ));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(_) => return Err(invalid("session owner discovery is unavailable")),
        }
        let address: serde_json::Value = serde_json::from_slice(
            &std::fs::read(&address_path)
                .map_err(|_| invalid("session owner discovery is unavailable"))?,
        )
        .map_err(|_| invalid("session owner discovery record is invalid"))?;
        let instance = address
            .get("instance")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| invalid("session owner discovery record is invalid"))?;
        let instance_id = uuid::Uuid::parse_str(instance)
            .map_err(|_| invalid("session owner discovery record is invalid"))?;
        let pid = address
            .get("pid")
            .and_then(serde_json::Value::as_u64)
            .and_then(|pid| u32::try_from(pid).ok())
            .filter(|pid| *pid > 1)
            .ok_or_else(|| invalid("session owner discovery record is invalid"))?;
        let socket = directory.join("control.sock");
        if address.get("owner_id").and_then(serde_json::Value::as_str) != Some(&owner_id)
            || instance_id.is_nil()
            || instance_id.simple().to_string() != instance
            || address.get("contract").and_then(serde_json::Value::as_u64) != Some(1)
            || address.get("socket").and_then(serde_json::Value::as_str)
                != Some(socket.to_string_lossy().as_ref())
        {
            return Err(invalid("session owner discovery record is invalid"));
        }
        let owner_native = match cccc_core::local_sessions::NativeHost::capture(pid) {
            Ok(native) => native,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(_) => return Err(invalid("session owner process identity is unavailable")),
        };
        match std::fs::symlink_metadata(&socket) {
            Ok(metadata) if metadata.file_type().is_socket() => {}
            Ok(_) => return Err(invalid("session owner socket is invalid")),
            Err(_) => return Err(invalid("session owner socket is unavailable")),
        }
        let exchange = async {
            let socket_path = cccc_core::unix_socket_path::SocketPath::new(&socket)?;
            let stream = UnixStream::connect(&socket_path.path).await?;
            drop(socket_path);
            let peer_pid = stream
                .peer_cred()?
                .pid()
                .and_then(|pid| u32::try_from(pid).ok());
            if peer_pid != Some(pid) {
                return Err(invalid("session owner socket peer identity changed"));
            }
            let mut stream = BufReader::new(stream);
            let hello = serde_json::json!({"op":"hello","contract":1});
            let mut frame = serde_json::to_vec(&hello).map_err(invalid)?;
            frame.push(b'\n');
            stream.get_mut().write_all(&frame).await?;
            let hello = read_owner_frame(&mut stream).await?;
            if hello["result"] != "hello"
                || hello["contract"] != 1
                || hello["instance"] != instance
                || hello["pid"] != pid
            {
                return Err(invalid("session owner identity or contract changed"));
            }
            // Older live owners omit this capability (or report zero). They
            // cannot host an enrolled case launch: enrollment requires stopped
            // Actors and an owner advertising both case MCP capabilities.
            // Treat only that explicit legacy shape as verified non-case;
            // malformed or unknown capability values are uncertain and fail closed.
            let peer_classification = match hello.get("mcp_peer_classification") {
                None => 0,
                Some(value) => value
                    .as_u64()
                    .ok_or_else(|| invalid("session owner peer classification is invalid"))?,
            };
            match peer_classification {
                0 => return Ok(None),
                1 => {}
                _ => return Err(invalid("session owner peer classification is unsupported")),
            }
            let mut request =
                serde_json::to_vec(&RegistrationRequest::McpClassifyPeer).map_err(invalid)?;
            request.push(b'\n');
            stream.get_mut().write_all(&request).await?;
            let response = read_owner_frame(&mut stream).await?;
            match serde_json::from_value::<RegistrationResponse>(response).map_err(invalid)? {
                RegistrationResponse::McpPeerClassified {
                    registration,
                    owner_id: response_owner,
                    instance: response_instance,
                    pid: response_pid,
                    case_actor,
                } if registration == REGISTRATION_API
                    && response_owner == owner_id
                    && response_instance == instance
                    && response_pid == pid =>
                {
                    Ok(Some(case_actor))
                }
                RegistrationResponse::Failed { error } => Err(io::Error::other(format!(
                    "{}: {}",
                    error.code, error.message
                ))),
                _ => Err(invalid(
                    "session owner returned an invalid peer classification",
                )),
            }
        };
        let classified = tokio::time::timeout(Duration::from_secs(3), exchange)
            .await
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::TimedOut,
                    "session owner classification timed out",
                )
            })?;
        if !owner_native.alive() {
            return Err(invalid("session owner process identity changed"));
        }
        match classified {
            Ok(Some(true)) if matched => {
                return Err(invalid("MCP peer matches multiple active case Actors"));
            }
            Ok(Some(true)) => matched = true,
            Ok(Some(false)) | Ok(None) => {}
            Err(error) => return Err(error),
        }
    }
    Ok(matched)
}

#[cfg(unix)]
async fn read_owner_frame(
    stream: &mut tokio::io::BufReader<tokio::net::UnixStream>,
) -> io::Result<serde_json::Value> {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt};
    let mut frame = Vec::new();
    stream
        .take(MAX_RESPONSE_BYTES + 1)
        .read_until(b'\n', &mut frame)
        .await?;
    if frame.len() as u64 > MAX_RESPONSE_BYTES || frame.last() != Some(&b'\n') {
        return Err(invalid("session owner response is incomplete or too large"));
    }
    serde_json::from_slice(&frame).map_err(invalid)
}

#[cfg(not(unix))]
pub async fn register(
    _home: &HomeLayout,
    _binding: &Binding,
    _report: &Registration,
) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "owned MCP registration requires a Unix session owner",
    ))
}

#[cfg(not(unix))]
pub async fn case_peer_requires_binding(_home: &HomeLayout) -> io::Result<bool> {
    Ok(false)
}

#[cfg(not(unix))]
pub async fn authorize(
    _home: &HomeLayout,
    _binding: &Binding,
) -> io::Result<Option<ManagedAuthorization>> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "managed MCP authorization requires a Unix session owner",
    ))
}

#[cfg(unix)]
fn invalid(message: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_string())
}
