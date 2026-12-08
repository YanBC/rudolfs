// Copyright (c) 2021 Jason White
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.
use std::net::{SocketAddr, ToSocketAddrs};
use std::path::PathBuf;
use std::time::Duration;

use hex::FromHex;
use structopt::StructOpt;

use tracing_subscriber::filter::EnvFilter;
use tracing_subscriber::filter::LevelFilter;

use rudolfs::{Cache, LocalServerBuilder, OssServerBuilder, S3ServerBuilder};

// Additional help to append to the end when `--help` is specified.
static AFTER_HELP: &str = include_str!("help.md");

#[derive(StructOpt)]
#[structopt(after_help = AFTER_HELP)]
struct Args {
    #[structopt(flatten)]
    global: GlobalArgs,

    #[structopt(subcommand)]
    backend: Backend,
}

#[derive(StructOpt)]
enum Backend {
    /// Starts the server with S3 as the storage backend.
    #[structopt(name = "s3")]
    S3(S3Args),

    /// Starts the server with SF Express OSS as the storage backend.
    #[structopt(name = "oss")]
    Oss(OssArgs),

    /// Starts the server with the local disk as the storage backend.
    #[structopt(name = "local")]
    Local(LocalArgs),
}

#[derive(StructOpt)]
struct GlobalArgs {
    /// The host or address to listen on. If this is not specified, then
    /// `0.0.0.0` is used where the port can be specified with `--port`
    /// (port 8080 is used by default if that is also not specified).
    #[structopt(long = "host", env = "RUDOLFS_HOST")]
    host: Option<String>,

    /// The port to bind to. This is only used if `--host` is not specified.
    #[structopt(long = "port", default_value = "8080", env = "PORT")]
    port: u16,

    /// Encryption key to use.
    #[structopt(
        long = "key",
        parse(try_from_str = FromHex::from_hex),
        env = "RUDOLFS_KEY"
    )]
    key: Option<[u8; 32]>,

    /// Root directory of the object cache. If not specified or if the local
    /// disk is the storage backend, then no local disk cache will be used.
    #[structopt(long = "cache-dir", env = "RUDOLFS_CACHE_DIR")]
    cache_dir: Option<PathBuf>,

    /// Maximum size of the cache, in bytes. Set to 0 for an unlimited cache
    /// size.
    #[structopt(
        long = "max-cache-size",
        default_value = "50 GiB",
        env = "RUDOLFS_MAX_CACHE_SIZE"
    )]
    max_cache_size: human_size::Size,

    /// Logging level to use. Example: "debug"
    #[structopt(
        long = "log-level",
        default_value = "info",
        env = "RUDOLFS_LOG"
    )]
    log_level: LevelFilter,
}

#[derive(StructOpt)]
struct S3Args {
    /// Amazon S3 bucket to use.
    #[structopt(long, env = "RUDOLFS_S3_BUCKET")]
    bucket: String,

    /// Amazon S3 path prefix to use: `<prefix>/<namespace>/<oid>`
    /// Passing an empty string omits the prefix: `<namespace>/<oid>`.
    #[structopt(long, default_value = "lfs", env = "RUDOLFS_S3_PREFIX")]
    prefix: String,

    /// The base URL of your CDN. If specified, then all download URLs will be
    /// prefixed with this URL.
    #[structopt(long = "cdn", env = "RUDOLFS_S3_CDN")]
    cdn: Option<String>,
}

#[derive(StructOpt)]
struct OssArgs {
    /// OSS origin URL (HTTP or HTTPS).
    #[structopt(long, env = "OSS_ENDPOINT")]
    endpoint: String,

    /// OSS namescope, without the AUTH_ prefix.
    #[structopt(long, env = "OSS_NAMESCOPE")]
    namescope: String,

    /// Existing OSS container (bucket).
    #[structopt(long, env = "OSS_CONTAINER")]
    container: String,

    /// OSS X-Auth-User credential.
    #[structopt(long, env = "OSS_AUTHUSER", hide_env_values = true)]
    auth_user: String,

    /// OSS X-Auth-Key credential.
    #[structopt(long, env = "OSS_AUTHKEY", hide_env_values = true)]
    auth_key: String,

    /// Object path prefix. Empty omits the prefix.
    #[structopt(long, default_value = "lfs", env = "RUDOLFS_OSS_PREFIX")]
    prefix: String,

    /// Proxy for OSS traffic, including authentication.
    #[structopt(long, env = "OSS_PROXY")]
    proxy: Option<String>,

    /// Seconds allowed to connect to OSS.
    #[structopt(
        long,
        default_value = "30",
        env = "RUDOLFS_OSS_CONNECT_TIMEOUT",
        parse(try_from_str = parse_timeout)
    )]
    connect_timeout: Duration,

    /// Seconds allowed for each whole OSS request, including the object
    /// body. Large transfers over slow links need a longer limit.
    #[structopt(
        long,
        default_value = "3600",
        env = "RUDOLFS_OSS_REQUEST_TIMEOUT",
        parse(try_from_str = parse_timeout)
    )]
    request_timeout: Duration,
}

/// Parses a positive number of whole seconds.
fn parse_timeout(value: &str) -> Result<Duration, String> {
    match value.parse::<u64>() {
        Ok(0) => Err("timeout must be at least 1 second".into()),
        Ok(secs) => Ok(Duration::from_secs(secs)),
        Err(_) => Err("timeout must be a whole number of seconds".into()),
    }
}

#[derive(StructOpt)]
struct LocalArgs {
    /// Directory where the LFS files should be stored. This directory will be
    /// created if it does not exist.
    #[structopt(long, env = "RUDOLFS_LOCAL_PATH")]
    path: PathBuf,
}

impl Args {
    async fn main(self) -> Result<(), Box<dyn std::error::Error>> {
        // Initialize logging.
        tracing_subscriber::fmt()
            .with_env_filter(
                EnvFilter::from_default_env().add_directive(
                    // Filter directive for this crate specifically. This will
                    // not override any directives from RUST_LOG unless it
                    // overlaps.
                    format!(
                        "{}={}",
                        env!("CARGO_PKG_NAME"),
                        self.global.log_level
                    )
                    .parse()?,
                ),
            )
            .init();

        // Find a socket address to bind to. This will resolve domain names.
        let addr = match self.global.host {
            Some(ref host) => host
                .to_socket_addrs()?
                .next()
                .unwrap_or_else(|| SocketAddr::from(([0, 0, 0, 0], 8080))),
            None => SocketAddr::from(([0, 0, 0, 0], self.global.port)),
        };

        tracing::info!("Initializing storage...");

        match self.backend {
            Backend::S3(s3) => s3.run(addr, self.global).await?,
            Backend::Oss(oss) => oss.run(addr, self.global).await?,
            Backend::Local(local) => local.run(addr, self.global).await?,
        }

        Ok(())
    }
}

impl S3Args {
    async fn run(
        self,
        addr: SocketAddr,
        global_args: GlobalArgs,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut builder = S3ServerBuilder::new(self.bucket);
        builder.prefix(self.prefix);

        if let Some(key) = global_args.key {
            builder.key(key);
        }

        if let Some(cdn) = self.cdn {
            builder.cdn(cdn);
        }

        if let Some(cache_dir) = global_args.cache_dir {
            let max_cache_size = global_args
                .max_cache_size
                .into::<human_size::Byte>()
                .value() as u64;
            builder.cache(Cache::new(cache_dir, max_cache_size));
        }

        builder.run(addr).await
    }
}

impl OssArgs {
    async fn run(
        self,
        addr: SocketAddr,
        global_args: GlobalArgs,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut builder = OssServerBuilder::new(
            self.endpoint,
            self.namescope,
            self.container,
            self.auth_user,
            self.auth_key,
        );
        builder
            .prefix(self.prefix)
            .connect_timeout(self.connect_timeout)
            .request_timeout(self.request_timeout);
        if let Some(proxy) = self.proxy {
            builder.proxy(proxy);
        }
        if let Some(key) = global_args.key {
            builder.key(key);
        }
        if let Some(cache_dir) = global_args.cache_dir {
            let max_cache_size = global_args
                .max_cache_size
                .into::<human_size::Byte>()
                .value() as u64;
            builder.cache(Cache::new(cache_dir, max_cache_size));
        }
        builder.run(addr).await
    }
}

impl LocalArgs {
    async fn run(
        self,
        addr: SocketAddr,
        global_args: GlobalArgs,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut builder = LocalServerBuilder::new(self.path);

        if let Some(key) = global_args.key {
            builder.key(key);
        }

        if let Some(cache_dir) = global_args.cache_dir {
            let max_cache_size = global_args
                .max_cache_size
                .into::<human_size::Byte>()
                .value() as u64;
            builder.cache(Cache::new(cache_dir, max_cache_size));
        }

        builder.run(addr).await
    }
}

#[tokio::main]
async fn main() {
    let exit_code = if let Err(err) = Args::from_args().main().await {
        tracing::error!("{err}");
        1
    } else {
        0
    };

    std::process::exit(exit_code);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_timeouts() {
        assert_eq!(parse_timeout("3600"), Ok(Duration::from_secs(3600)));
        assert!(parse_timeout("0").is_err());
        assert!(parse_timeout("-1").is_err());
        assert!(parse_timeout("1.5").is_err());
        assert!(parse_timeout("").is_err());
    }

    #[test]
    fn oss_timeout_defaults_and_flags() {
        let base = [
            "rudolfs",
            "oss",
            "--endpoint",
            "https://oss.example",
            "--namescope",
            "NS",
            "--container",
            "c",
            "--auth-user",
            "u",
            "--auth-key",
            "k",
        ];
        let oss = |args: &[&str]| match Args::from_iter_safe(args) {
            Ok(Args {
                backend: Backend::Oss(oss),
                ..
            }) => Ok(oss),
            Ok(_) => panic!("not the oss backend"),
            Err(e) => Err(e),
        };
        // Skip when the environment overrides the defaults.
        if std::env::var_os("RUDOLFS_OSS_CONNECT_TIMEOUT").is_none()
            && std::env::var_os("RUDOLFS_OSS_REQUEST_TIMEOUT").is_none()
        {
            let args = oss(&base).unwrap();
            assert_eq!(args.connect_timeout, Duration::from_secs(30));
            assert_eq!(args.request_timeout, Duration::from_secs(3600));
        }
        let mut custom = base.to_vec();
        custom.extend(["--connect-timeout", "5", "--request-timeout", "7200"]);
        let args = oss(&custom).unwrap();
        assert_eq!(args.connect_timeout, Duration::from_secs(5));
        assert_eq!(args.request_timeout, Duration::from_secs(7200));
        let mut zero = base.to_vec();
        zero.extend(["--request-timeout", "0"]);
        assert!(oss(&zero).is_err());
    }
}
