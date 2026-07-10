# Ice RPC 框架

一个受 ZeroC Ice 启发的现代、高性能 Rust RPC 框架，提供简洁的 API 和强大的功能。

## ✨ 核心特性

### 🚀 高性能传输层
- **多协议支持**: TCP、UDP、SSL/TLS、WebSocket、HTTP/2、HTTP/3、IPC
- **零拷贝序列化**: 使用 bincode 进行高效的二进制序列化
- **流式传输**: 基于 Stream/Sink 模式的异步 I/O
- **连接复用**: 单个连接支持多个并发请求

### 🎯 类型安全的 API
- **宏驱动开发**: `#[ice_service]` 宏自动生成类型安全的代码
- **编译时检查**: 所有 RPC 调用在编译时进行类型验证
- **自动代码生成**: 减少样板代码，提高开发效率

### 🔒 安全性
- **TLS 加密**: 内置 SSL/TLS 支持，保护通信安全
- **证书验证**: 支持自定义证书和 CA 验证
- **安全的序列化**: 防止序列化漏洞

### 🔄 双向 RPC
- **双向通信**: 客户端和服务器可以互相调用
- **回调支持**: 服务器可以主动向客户端推送消息
- **异步处理**: 完全异步的回调机制

## 📦 安装

在 `Cargo.toml` 中添加：

```toml
[dependencies]
ice0 = "0.0.1"
ice0-macro = "0.1.0"
tokio = { version = "1.35", features = ["full"] }
```

## 🚀 快速开始

### 1. 定义服务接口

```rust
use ice0::prelude::*;
use ice0_macro::ice_service;

#[ice_service]
pub trait Greeter {
    async fn say_hello(&self, name: String) -> String;
    async fn add(&self, a: i32, b: i32) -> i32;
}
```

### 2. 实现服务

```rust
use std::sync::Arc;

struct GreeterImpl;

#[ice0::async_trait]
impl Greeter for GreeterImpl {
    async fn say_hello(&self, name: String) -> String {
        format!("Hello, {}!", name)
    }
    
    async fn add(&self, a: i32, b: i32) -> i32 {
        a + b
    }
}
```

### 3. 启动服务器

```rust
use ice0::ObjectAdapter;
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 创建 ObjectAdapter
    let adapter = ObjectAdapter::new(
        "SimpleAdapter",
        vec![ice0::parse_endpoint("tcp -h 127.0.0.1 -p 10000")?]
    )?;
    
    // 注册服务
    let servant = Arc::new(GreeterImpl);
    adapter.add_servant("greeter", servant)?;
    
    // 激活适配器
    adapter.activate()?;
    
    println!("Server started on port 10000");
    
    // 等待关闭信号
    tokio::signal::ctrl_c().await?;
    
    Ok(())
}
```

### 4. 创建客户端

```rust
use ice0::Communicator;
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 创建 Communicator
    let communicator = Communicator::new()?;
    
    // 创建代理
    let proxy = communicator.string_to_proxy("greeter:tcp -h 127.0.0.1 -p 10000")?;
    
    // 类型转换
    let greeter = GreeterPrx::checked_cast(proxy)?;
    
    // 调用远程方法
    let result = greeter.say_hello("World".to_string()).await?;
    println!("Result: {}", result);
    
    let sum = greeter.add(10, 20).await?;
    println!("Sum: {}", sum);
    
    Ok(())
}
```

## 🌐 支持的传输协议

### TCP（默认）
```rust
let endpoint = ice0::parse_endpoint("tcp -h 127.0.0.1 -p 8080")?;
```

### SSL/TLS
```rust
let endpoint = ice0::parse_endpoint("ssl -h 127.0.0.1 -p 8443")?;
```

### WebSocket
```rust
let endpoint = ice0::parse_endpoint("ws -h example.com -p 8080")?;
// 或安全连接
let endpoint = ice0::parse_endpoint("wss -h example.com -p 443")?;
```

### HTTP/2
```rust
let endpoint = ice0::parse_endpoint("http2 -h 127.0.0.1 -p 8080")?;
```

### HTTP/3 (QUIC)
```rust
let endpoint = ice0::parse_endpoint("http3 -h 127.0.0.1 -p 8443")?;
```

### IPC（Unix Domain Socket / Named Pipe）
```rust
let endpoint = ice0::parse_endpoint("ipc -p /tmp/ice.sock")?;
```

## 🎨 高级特性

### 双向 RPC

```rust
// 服务器端可以调用客户端的方法
#[ice_service]
pub trait Callback {
    async fn on_event(&self, data: String);
}

// 客户端实现回调
struct CallbackImpl;

#[ice0::async_trait]
impl Callback for CallbackImpl {
    async fn on_event(&self, data: String) {
        println!("Received event: {}", data);
    }
}

// 注册回调
let callback = Arc::new(CallbackImpl);
adapter.add_servant("callback", callback)?;
```

### 自定义序列化

```rust
use ice0::Message;
use serde::{Serialize, Deserialize};

#[derive(Serialize, Deserialize)]
pub struct CustomData {
    pub id: u64,
    pub payload: Vec<u8>,
}

impl Message for CustomData {
    // 自定义序列化逻辑
}
```

### 中间件支持

```rust
use ice0::middleware::Middleware;

struct LoggingMiddleware;

impl Middleware for LoggingMiddleware {
    async fn before_request(&self, request: &mut Request) {
        println!("Request: {:?}", request);
    }
    
    async fn after_response(&self, response: &mut Response) {
        println!("Response: {:?}", response);
    }
}

// 注册中间件
adapter.add_middleware(LoggingMiddleware);
```

## 📊 性能特性

- **低延迟**: 基于 tokio 的异步运行时，支持百万级并发连接
- **高吞吐**: 零拷贝序列化和连接复用，最大化网络利用率
- **内存效率**: 使用 Arc 和零拷贝技术，最小化内存分配
- **可扩展**: 模块化设计，易于扩展和定制

## 🔧 配置选项

### 服务器配置

```rust
let adapter = ObjectAdapter::new(
    "MyAdapter",
    vec![
        ice0::parse_endpoint("tcp -h 0.0.0.0 -p 8080")?,
        ice0::parse_endpoint("ssl -h 0.0.0.0 -p 8443")?,
    ]
)?;

// 配置 TLS
let tls_config = ice0::TlsConfig::builder()
    .certificate("server.crt")
    .private_key("server.key")
    .ca_certificates(vec!["ca.crt"])
    .verify_client(true)
    .build()?;

adapter.set_tls_config(tls_config);
```

### 客户端配置

```rust
let communicator = Communicator::new()?;

// 配置连接参数
let proxy = communicator.string_to_proxy(
    "greeter:tcp -h 127.0.0.1 -p 8080 -t 5000"
)?;

// 配置超时
proxy.set_timeout(Duration::from_secs(5));
```

## 📚 示例

查看 `examples/` 目录获取更多示例：

```bash
# 运行简单示例
cargo run --example simple_server
cargo run --example simple_client

# 运行双向 RPC 示例
cargo run --example bidirectional_server
cargo run --example bidirectional_client

# 运行多协议示例
cargo run --example websocket_server
cargo run --example websocket_client
```

## 🏗️ 架构

```
ice/
├── ice/              # 核心库
│   ├── src/
│   │   ├── transport/    # 传输层抽象
│   │   ├── endpoints/    # 协议实现（TCP/SSL/WS/HTTP2/HTTP3/IPC/UDP）
│   │   ├── multiplexer/  # 连接复用
│   │   ├── adapter/      # ObjectAdapter
│   │   └── ...
├── ice0-macro/        # 过程宏
├── icegrid/          # 服务注册与发现
└── examples/         # 示例代码
```

## 🎯 设计原则

1. **简洁性**: API 设计简单直观，易于上手
2. **性能**: 零开销抽象，最大化运行时性能
3. **安全性**: 编译时类型检查，运行时安全保障
4. **可扩展性**: 模块化设计，易于扩展新功能
5. **兼容性**: 遵循 ZeroC Ice 的协议规范

## 📖 文档

- [API 文档](https://docs.rs/ice)
- [用户指南](docs/guide.md)
- [架构说明](docs/ARCHITECTURE.md)
- [迁移指南](docs/MIGRATION.md)

## 🤝 贡献

欢迎贡献！请参阅 [CONTRIBUTING.md](CONTRIBUTING.md) 了解更多信息。

## 📄 许可证

本项目采用 MIT 许可证 - 详见 [LICENSE](LICENSE) 文件。

## 🙏 致谢

- 感谢 [ZeroC Ice](https://zeroc.com/) 的启发
- 感谢 Rust 社区的出色工具和支持

## 📞 联系方式

- 邮箱: itfront@163.com
- GitHub: [https://github.com/xfront/ice0](https://github.com/yourusername/ice)

---

**注意**: 本项目仍在积极开发中，API 可能会有变化。请在生产环境使用前仔细测试。

