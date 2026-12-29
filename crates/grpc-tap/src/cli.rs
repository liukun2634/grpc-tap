use std::net::SocketAddr;
use std::path::PathBuf;

use clap::{Args, Parser, Subcommand, ValueEnum};

use crate::analyze::AnalyzeFormat;

#[derive(Debug, Parser)]
#[command(
    name = "grpc-tap",
    version,
    about = "Transparent gRPC/HTTP2 diagnostic proxy, live Protobuf decoder, recorder/replayer, fault injector, and Ratatui TUI"
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Start the transparent HTTP/2 gRPC diagnostic reverse proxy
    Proxy(Box<ProxyArgs>),
    /// Run the embedded zero-dependency gRPC demo server standalone
    Demo(DemoArgs),
    /// Replay recorded Unary gRPC traffic from a JSONL capture file
    Replay(ReplayArgs),
    /// Analyze a recorded JSONL traffic capture offline
    Analyze(AnalyzeArgs),
    /// Run a reproducible Direct vs Proxy gRPC benchmark
    Bench(BenchArgs),
}

#[derive(Debug, Args)]
pub struct ProxyArgs {
    /// Local listen address for incoming gRPC HTTP/2 traffic
    #[arg(long, default_value = "127.0.0.1:50052")]
    pub listen: SocketAddr,

    /// Upstream gRPC target URL (e.g. http://127.0.0.1:50051 or https://api.example.com:443)
    #[arg(long, default_value = "http://127.0.0.1:50051")]
    pub upstream: String,

    /// Launch an embedded demo gRPC server (Unary + Streaming + Reflection) as upstream
    #[arg(long)]
    pub demo: bool,

    /// Generate synthetic demo traffic automatically (enabled by default with --demo --tui)
    #[arg(long)]
    pub demo_traffic: bool,

    /// Load one or more compiled FileDescriptorSet files (.binpb) for schema decoding
    #[arg(long = "descriptor-set")]
    pub descriptor_sets: Vec<PathBuf>,

    /// Compile and load one or more .proto files directly (pure Rust via protox, no protoc needed)
    #[arg(long = "proto")]
    pub proto_files: Vec<PathBuf>,

    /// Additional include directories for --proto compilation
    #[arg(long = "proto-include")]
    pub proto_includes: Vec<PathBuf>,

    /// Query upstream gRPC Server Reflection (v1 / v1alpha) on startup to auto-load descriptors
    #[arg(long)]
    pub reflect: bool,

    /// Launch the interactive Ratatui terminal dashboard
    #[arg(long)]
    pub tui: bool,

    /// Record captured RPC telemetry and payloads to a JSONL file
    #[arg(long)]
    pub record: Option<PathBuf>,

    /// Write a JSON analytics summary report on shutdown
    #[arg(long)]
    pub report_json: Option<PathBuf>,

    /// Write a Markdown analytics summary report on shutdown
    #[arg(long)]
    pub report_md: Option<PathBuf>,

    /// Slow RPC threshold in milliseconds
    #[arg(long, default_value_t = 100)]
    pub slow_ms: u64,

    /// Large payload threshold in KiB
    #[arg(long, default_value_t = 64)]
    pub large_kb: u64,

    /// Upstream HTTP/2 connection pool size
    #[arg(long, default_value_t = 4)]
    pub pool_size: usize,

    /// Inject fixed L7 latency (milliseconds) before forwarding
    #[arg(long, default_value_t = 0)]
    pub inject_latency_ms: u64,

    /// Inject random L7 latency jitter (0..=ms) before forwarding
    #[arg(long, default_value_t = 0)]
    pub inject_jitter_ms: u64,

    /// Inject a gRPC error status with probability (<CODE_OR_NAME>:<0.0..=1.0>, e.g. UNAVAILABLE:0.1)
    #[arg(long)]
    pub inject_status: Option<String>,

    /// Restrict fault injection to methods matching this prefix (e.g. demo.orders.OrderService/)
    #[arg(long)]
    pub inject_method: Option<String>,
}

#[derive(Debug, Args)]
pub struct DemoArgs {
    /// Listen address for the standalone demo gRPC server
    #[arg(long, default_value = "127.0.0.1:50051")]
    pub listen: SocketAddr,
}

#[derive(Debug, Args)]
pub struct ReplayArgs {
    /// Path to recorded traffic JSONL file
    pub file: PathBuf,

    /// Target gRPC server URL to replay requests against
    #[arg(long)]
    pub target: String,

    /// Replay speed multiplier (1.0 = original timing, 0 = as fast as possible)
    #[arg(long, default_value_t = 1.0)]
    pub speed: f64,

    /// Concurrent replay workers
    #[arg(long, default_value_t = 1)]
    pub concurrency: usize,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum OutputFormatArg {
    Table,
    Json,
    Markdown,
}

impl From<OutputFormatArg> for AnalyzeFormat {
    fn from(value: OutputFormatArg) -> Self {
        match value {
            OutputFormatArg::Table => AnalyzeFormat::Table,
            OutputFormatArg::Json => AnalyzeFormat::Json,
            OutputFormatArg::Markdown => AnalyzeFormat::Markdown,
        }
    }
}

#[derive(Debug, Args)]
pub struct AnalyzeArgs {
    /// Path to recorded traffic JSONL file
    pub file: PathBuf,

    /// Output format
    #[arg(long, value_enum, default_value_t = OutputFormatArg::Table)]
    pub format: OutputFormatArg,

    /// Slow RPC threshold in milliseconds
    #[arg(long, default_value_t = 100)]
    pub slow_ms: u64,

    /// Large payload threshold in KiB
    #[arg(long, default_value_t = 64)]
    pub large_kb: u64,
}

#[derive(Debug, Args)]
pub struct BenchArgs {
    /// Direct gRPC target URL
    #[arg(long)]
    pub target: Option<String>,

    /// Optional grpc-tap proxy URL to compare against Direct
    #[arg(long)]
    pub proxy: Option<String>,

    /// Number of concurrent gRPC client tasks
    #[arg(long, default_value_t = 16)]
    pub clients: usize,

    /// Total Unary RPC requests per benchmark run
    #[arg(long, default_value_t = 20_000)]
    pub requests: u64,

    /// Spin up an embedded demo server and grpc-tap proxy automatically
    #[arg(long)]
    pub demo: bool,
}
