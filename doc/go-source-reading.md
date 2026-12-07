# Go 源码阅读路线（标准库 + 本仓依赖链）

从"学 Go"而不是"学 sweet"的角度，看标准库与本仓依赖（含间接依赖）里最值得读的源码。
排序依据是**知识点密度 ÷ 阅读成本**；行数均为本机实测（Go 1.27.3、grpc v1.84.0、x/net v0.57.0），
可用 `wc -l` 复核。

## 结论

只读一个：**`golang.org/x/net/http2`（含 `hpack`）**。

1. **双重身份** —— 它是 grpc 传输层的**帧编解码与头压缩来源**，也是 Go 生态 HTTP/2 的参考实现。
   但标准库已经不 vendor 它了：Go 1.27.3 实测，主体搬进了 `net/http/internal/http2`（`frame.go` 1905、
   `server.go` 3238、`transport.go` 3267 行），`$GOROOT/src/vendor/golang.org/x/net/http2` 只剩 `hpack`，
   `net/http/http2.go` 注明 "the x/net package is no longer synchronized with std"。
   两份实现已脱钩：**grpc 链接的仍是 x/net**，所以要读的是 module cache 里那份。
2. **本仓真的在用** —— x/net 的 8 个包里有 4 个服务于 HTTP/2：`http2`、`http2/hpack`、`http/httpguts`、`idna`。
3. **学的是硬功夫** —— 字节序、状态机、流控、批量写，而不是框架用法。

## 本仓的依赖实况

`go list -deps ./...`（不含标准库）：

| module                       | 编译进来的包数 | 具体包                                                                                                                     |
|------------------------------|----------------|----------------------------------------------------------------------------------------------------------------------------|
| `google.golang.org/grpc`     | 70             | —                                                                                                                          |
| `google.golang.org/protobuf` | 39             | —                                                                                                                          |
| `golang.org/x/net`           | 8              | `http/httpguts`、`http2`、`http2/hpack`、`idna`、`internal/httpcommon`、`internal/httpsfv`、`internal/timeseries`、`trace` |
| `golang.org/x/text`          | 4              | `secure/bidirule`、`transform`、`unicode/bidi`、`unicode/norm`                                                             |
| `golang.org/x/sys`           | 1              | `unix`                                                                                                                     |
| `google.golang.org/genproto` | 1              | `googleapis/rpc/status`                                                                                                    |

四条间接依赖的来源（`go mod why -m`）：

- `x/net` ← grpc → `x/net/trace`
- `x/sys` ← grpc → grpc/internal → `x/sys/unix`
- `x/text` ← grpc/internal/transport → x/net/http2 → idna → `x/text/secure/bidirule`
- `genproto/googleapis/rpc` ← grpc/status

## 一、标准库：先打地基

| 文件                 | 行数 | 学什么                                                |
|----------------------|------|-------------------------------------------------------|
| `context/context.go` | 807  | 接口 + 树形取消传播 + 值的并发安全；Go 工程习惯的核心 |
| `sync/mutex.go`      | 66   | 饥饿模式与正常模式的切换；短到可以逐行读              |
| `sync/waitgroup.go`  | 260  | `Add`/`Wait` 的原子计数与信号量配合                   |
| `sync/once.go`       | 80   | 双重检查 + 原子状态，最小的"只执行一次"               |
| `sync/pool.go`       | 309  | per-P 私有/共享队列，GC 友好的对象复用典范            |
| `runtime/chan.go`    | 956  | channel 的真实实现：环形缓冲、sudog 等待队列          |
| `runtime/slice.go`   | 562  | 扩容策略与内存拷贝；理解 `append` 的代价              |
| `errors/errors.go`   | 90   | `Is`/`As`/`Unwrap` 的遍历链                           |
| `errors/wrap.go`     | 209  | 包装错误的信息保留策略                                |
| `io/io.go`           | 750  | 接口组合的教科书：`Reader`/`Writer`/`Closer`          |
| `net/http/server.go` | 4315 | 只读 `conn.serve` 一段：每连接一 goroutine + 读循环   |

配套读 [java-to-go-interview.md](java-to-go-interview.md)（GMP、GC、channel/map/slice 的运行时行为）。

## 二、直接依赖

grpc（`v1.84.0`）：

| 文件                                       | 行数 | 学什么                                                         |
|--------------------------------------------|------|----------------------------------------------------------------|
| `internal/transport/transport.go`          | 878  | 连接抽象、流生命周期、GOAWAY 处理                              |
| `internal/transport/controlbuf.go`         | 1051 | 写调度队列：控制帧与数据帧的优先级                             |
| `internal/transport/http2_client.go`       | 1920 | 自研 HTTP/2 客户端：preface、SETTINGS、BDP 估算流控、keepalive |
| `internal/transport/http2_server.go`       | 1520 | 服务端对称实现                                                 |
| `internal/grpcsync/event.go`               | 58   | 最小可用的"一次性广播"原语                                     |
| `internal/grpcsync/callback_serializer.go` | 124  | 把回调串行化到单 goroutine，避免锁                             |
| `internal/grpcsync/refcounted.go`          | 109  | 引用计数                                                       |
| `stream.go`                                | 2001 | 一次 RPC 的完整生命周期（从 `Invoke` 到 trailers）             |

protobuf（`v1.36.12`）：

- `internal/encoding` —— wire format：varint、length-delimited 的编解码
- `proto/impl` —— 反射 + `unsafe` 如何做到零拷贝

**插件化三层**值得单独看：`resolver` / `balancer` / `picker`。为什么把"解析 / 负载均衡 / 选择"拆成三层且每层可替换，
是接口设计的活教材 —— sweet 的 `resolver/resolver.go` 做的就是实现其中第一层。

## 三、间接依赖

| 包                                   | 行数                                                        | 评价                                                            |
|--------------------------------------|-------------------------------------------------------------|-----------------------------------------------------------------|
| `x/net/http2/hpack`                  | 1152（`hpack.go` 523 + `tables.go` 403 + `huffman.go` 226） | **精读**：动态表 + Huffman 编码，协议实现里最独立、最纯粹的一块 |
| `x/net/http2/frame.go`               | 1871                                                        | **精读**：帧格式与字节序                                        |
| `x/net/http2/transport.go`           | 3036                                                        | 客户端流控与连接复用                                            |
| `x/net/http2/server.go`              | 3217                                                        | 依赖 `http.Handler` 抽象，绕，优先级低                          |
| `x/net/idna` + `x/text/unicode/norm` | —                                                           | 窄，但能看出"DNS 名字为什么要特殊处理"                          |
| `x/sys/unix`                         | —                                                           | 系统调用薄封装，优先级低                                        |
| `genproto/googleapis/rpc/status`     | —                                                           | 生成码，别看                                                    |

## 建议阅读顺序

```text
context → sync → grpc/internal/grpcsync → grpc/{resolver,balancer,picker}
       → x/net/http2/hpack → x/net/http2/frame.go → grpc/internal/transport
```

逻辑：语言基础 → 并发原语 → grpc 怎么封装并发 → 插件化接口 → 协议实现（从 HPACK 到帧，再到完整传输层）。

## 本机路径

- 标准库：`/usr/local/go/src/`（`context`、`sync`、`runtime`、`errors`、`io`）
- 依赖：`/Users/hongxi/go/pkg/mod/google.golang.org/grpc@v1.84.0/internal/transport/`
- x/net：`/Users/hongxi/go/pkg/mod/golang.org/x/net@v0.57.0/http2/`（grpc 实际链接的那份）
- 标准库 HTTP/2 副本：`/usr/local/go/src/net/http/internal/http2/`（与 x/net 已脱钩，仅 `hpack` 仍取自 vendor）

## 一个提醒

读 `x/net/http2` 别从 `server.go` 开始 —— 它建立在 `http.Handler` 抽象上，绕。
先读 `hpack`（独立、纯粹），再读 `frame.go`（帧格式），最后回头看 `transport.go` 的客户端流控。

配套读 [gin-grpc-goroutine-model.md](gin-grpc-goroutine-model.md)：grpc 每条连接常驻
reader / loopy writer / keepalive 三类 goroutine，正好接上 `internal/transport` 的代码。
