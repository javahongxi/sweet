# Java 转 Go 面试速查：运行时对照与高频陷阱

> 面向主语言为 Java、面试 Go 岗位的开发者。每个知识点先给 **Java ↔ Go 对照**建立直觉，再列 **高频陷阱题**。案例尽量引用本项目（Sweet RPC）真实代码，方便面试时直接讲。

---

## 目录

1. [GMP 调度 vs JVM 线程模型](#一gmp-调度-vs-jvm-线程模型)
2. [GC：Go 三色标记 vs G1/ZGC](#二gcgo-三色标记-vs-g1zgc)
3. [channel 运行时行为](#三channel-运行时行为)
4. [map 运行时行为](#四map-运行时行为)
5. [slice 运行时行为](#五slice-运行时行为)
6. [fasthttp 与 HTTP 库生态](#六fasthttp-与-http-库生态)
7. [一页纸速记表](#七一页纸速记表)

---

## 一、GMP 调度 vs JVM 线程模型

### 1.1 概念对照

| 维度 | Java | Go |
|------|------|-----|
| 并发单元 | 平台线程（1:1 映射内核线程）；JDK21 起有虚拟线程（M:N） | goroutine（M:N 映射内核线程） |
| 调度者 | OS 内核抢占式调度；虚拟线程由 ForkJoinPool 调度 | **Go runtime 用户态调度器** |
| 栈 | 线程栈默认 ~1MB，固定 | goroutine 初始 2KB，**可动态伸缩** |
| 切换成本 | 内核态切换（系统调用） | 用户态切换，极低 |
| 单机并发量 | 千~万级线程 | 百万级 goroutine |

**关键叙事**：Go 的 goroutine 早于 JDK21 虚拟线程很多年就实现了 M:N 调度。JVM 虚拟线程的 `carries`/挂载卸载模型，和 Go 的 G 挂到 M 上执行、阻塞时分离，是**同一套思想**。面试官爱听这个对比。

### 1.2 GMP 三要素

- **G（goroutine）**：一个协程任务，自带栈、程序计数器。
- **M（machine）**：一个 OS 内核线程，真正执行代码。
- **P（processor）**：逻辑处理器，持有本地运行队列（runqueue），是 G 执行前必须绑定的上下文。数量默认 = `GOMAXPROCS`（CPU 核数）。

调度循环：M 绑定 P → 从 P 的本地队列取 G 执行 → G 阻塞则 M 与 G 分离 → P 寻找其他 M（或新建）继续跑队列里剩下的 G。

### 1.3 结合 Sweet 项目

`doc/go-runtime-optimization.md` 已记录的长生命周期 goroutine 分工（`readLoop` / `keepAlive` / `supervise` / `pump`），正是 GMP 友好设计：

- `readLoop` 阻塞在 `RecvMsg`（网络读）→ G 进入等待，M 让出，P 去跑别的 G。
- `supervise` 用 `select { case <-l.ctx.Done(): case <-l.lost: }` 多路复用，无事项时立即让出执行权。

面试可讲：**"我把阻塞 I/O 和 CPU 计算分到不同 goroutine，靠 channel 通信，让 runtime 调度器自然处理 M 的阻塞与再绑定。"**

### 1.4 高频陷阱题

**Q1：一个 goroutine 里写了 `for {}` 死循环（无函数调用、无 channel、无系统调用），会发生什么？**
- Go 1.14 **之前**：无法抢占，会独占 M+P，导致该 P 上其他 G 饿死（协作式抢占只在函数调用检查点生效）。
- Go 1.14 **之后**：基于信号（`SIGURG`）的**异步抢占**，调度器可强制打断，最长延迟约 10ms。
- Java 对比：Java 线程本来就是内核抢占式，`for{}` 只会吃满一个核，不会"饿死"其他线程（取决于 OS 调度）。

**Q2：`GOMAXPROCS` 设成多少？和 Java 线程池核心数是一个概念吗？**
- 默认 = CPU 核数，一般不用改。**不是**线程池概念——它是 P 的数量（并行度上限），不是"同时能跑多少 G"。goroutine 数量可以远超 `GOMAXPROCS`。
- 陷阱：容器里 CPU limit 被限制时，早期 Go 版本读的是宿主机核数，会导致 P 过多、频繁抢占。Go 1.25+ 才感知 cgroup 配额（`automaxprocs` 库曾是常见补丁）。

**Q3：一个 goroutine panic 了，其他 goroutine 会怎样？**
- 整个进程崩溃（除非被 `recover` 捕获）。Go **没有** Java "一个线程异常不影响其他线程"的隔离。
- Sweet 的 `supervise` 用 `defer recover()` 捕获后 `go l.supervise()` 重启，就是把隔离补回来。
- 记住：`recover` 只在**直接 defer 的同一层函数**生效，跨 goroutine 无法 recover。

---

## 二、GC：Go 三色标记 vs G1/ZGC

### 2.1 算法对照

| 维度 | Java G1 | Java ZGC | Go GC |
|------|---------|----------|-------|
| 标记 | 增量、SATB | 并发标记 | **三色标记 + 混合写屏障** |
| 整理/压缩 | 分区回收、可压缩 | 转发表压缩 | **不分代、不压缩**（标记-清除） |
| 停顿目标 | 可设 maxGCTimePercentage | <1ms | 目标是亚毫秒级，靠并发摊薄 |
| 分代 | Region 逻辑分代 | 分代（JDK21+） | **无分代**（截至本文，仍是全局回收） |
| 触发 | 堆占用阈值 | 分配速率/堆压力 | **堆增长倍数**（GOGC，默认 100%） |

**三色抽象**（Go/G1/ZGC 通用）：
- **白**：未访问，回收结束仍白 → 垃圾。
- **灰**：已访问，但其引用的对象还没扫完 → 待处理。
- **黑**：自己和其直接引用都扫完 → 存活。

并发标记的难点：**标记阶段程序还在跑**，对象引用关系会变，可能把"活对象"误标成垃圾。解法是**写屏障**：
- **插入屏障**（SATB，G1 用）：删除引用时记下来，标记结束时重看。
- **删除屏障 + 混合写屏障**（Go 1.8 起用）：新写入的对象一律标黑，被覆盖的旧引用转灰，保证不漏标。

### 2.2 触发与调优

- Go 靠 **`GOGC`** 控制：默认 100，含义是"当前堆活对象是上次 GC 后存活对象的 2 倍时触发"。设 200 → 更省 CPU 但更费内存；设 50 → 相反。
- Go 1.19+ 有 **`GOMEMLIMIT`**（软内存上限），接近上限时更积极 GC，防 OOM。
- **无停顿时间旋钮**：Go 没有 Java `-XX:MaxGCPauseMillis` 那种目标设定，它是靠并发标记 + `debug.SetGCPercent` 控制频率。

### 2.3 结合 Sweet 项目的 GC 友好设计

（详见 `doc/go-runtime-optimization.md`）
- `atomic.Value` / `atomic.Bool`：无锁、不产生堆分配，减少 GC 扫描的活跃栈。
- `append([]byte(nil), src...)`：复制字节而非引用 protobuf 大数组，避免小对象拖住大内存无法回收（**可达性分析**下等价于 Java 的 memory leak by reference）。
- `select/default` 非阻塞投递：避免 goroutine 堆积 → 避免大量活跃栈被扫描。

### 2.4 高频陷阱题

**Q1：Go 的 GC 需要 STW（Stop-The-World）吗？**
- 需要，但**极短**。开始和结束各有微秒级 STW（开标记、翻标志）。Java G1 的 STW 通常毫秒级，ZGC 亚毫秒。Go 靠并发标记把主要工作放在非 STW 阶段。

**Q2：`逃逸分析` 是什么？和 GC 什么关系？**
- 编译期决定变量放**栈**还是**堆**。栈上变量随函数返回自动销毁，不进 GC；堆上变量才需要 GC。
- 逃逸场景（Java 无此概念，务必记）：返回局部变量指针、赋给全局/接口、闭包捕获、`make([]T, n)` 太大或动态大小、放进 interface（如 `fmt.Println(x)` 会让 x 逃逸）。
- 陷阱：`&T{}` 返回给调用者 → 逃逸到堆；函数内 `return` 一个值拷贝 → 留在栈。

**Q3：怎么减少 GC 压力？**
- 复用对象（`sync.Pool`，类似 Java 的对象池 / ThreadLocal 缓冲）；预分配 slice/map 容量；少指针字段（GC 扫描成本与指针数成正比，`[]int` 比 `[]*int` 友好）；减少小对象频繁分配。

**Q4：`sync.Pool` 和 Java 的对象池（如线程池、Druid）一样吗？**
- 不一样。`sync.Pool` **随时可能被 GC 清空**（每次 GC 会丢弃池中对象），它只是"分摊分配尖峰"，不是"保证复用的连接池"。Druid 连接池有明确的借还和生命周期，不能类比成 Pool。

---

## 三、channel 运行时行为

### 3.1 概念对照

| 维度 | Java | Go |
|------|------|-----|
| 等价物 | `BlockingQueue` | `chan` |
| 无缓冲 | `SynchronousQueue`（handoff） | `make(chan T)` |
| 有缓冲 | `ArrayBlockingQueue(n)` | `make(chan T, n)` |
| 容量能否变 | ArrayBlockingQueue 固定 | **固定，永不扩容** |
| 满了之后 | `put` 阻塞 / `offer` 返回 false | 发送阻塞（`select+default` 则走 default） |

> ⚠️ **最常见的翻车点**：很多人误以为 channel 像 `ArrayList`/slice 会自动扩容。**错。** 缓冲大小是硬上限，写满就永久阻塞（除非有并发接收方或 `default`）。

### 3.2 底层结构（面试加分）

`runtime.hchan` 关键字段：
- `buf`：环形缓冲区指针（有缓冲时指向一块 `Qcount * elemsize` 的内存）。
- `qcount`：当前元素数；`dataqsiz`：缓冲容量。
- `sendx / recvx`：环形队列的读写下标。
- `sendq / recvq`：**等待发送/接收的 goroutine 队列**（sudog 链表）——无缓冲 channel 就靠这两个队列直接做内存拷贝传递，不经 buf。
- `lock`：一把互斥锁保护整个 hchan。

### 3.3 各种边界行为（高频考点）

| 操作 | 结果 |
|------|------|
| 向 `nil` channel 收/发 | **永久阻塞**（死锁，若所有 G 都阻塞 runtime 报 fatal） |
| 关闭 `nil` channel | **panic** |
| 重复关闭同一 channel | **panic** |
| 向已关闭 channel 发送 | **panic** |
| 从已关闭 channel 接收 | 返回剩余元素，取完后返回**零值**，`v, ok := <-ch` 的 `ok == false` |

`v, ok := <-ch`：`ok=false` 表示 channel 已关闭且缓冲区已空 → 这是 `range ch` 能自动结束的机制。

### 3.4 结合 Sweet 项目

- `nacos/conn.go`：`pushes: make(chan Push, 64)` —— 有界缓冲，削峰 + 背压。读循环 goroutine 往这里塞服务端推送，不必等业务方立即消费。
- `registry/nacos/nacos.go:deliver()`：`select { case w.ch <- insts: default: 丢弃 }` —— 慢消费者丢弃更新，保证一个卡住的 watcher 不阻塞整个广播。这是 channel + 背压的经典工程用法。

### 3.5 高频陷阱题

**Q1：什么时候该用无缓冲、什么时候有缓冲？**
- 无缓冲：**同步交接**，发送方必须确认接收方拿到（信号、结果传递、确保时序）。
- 有缓冲：**解耦生产消费速率**、削峰、限制并发数（信号量模式 `make(chan struct{}, n)`）。
- 陷阱：给 channel 加缓冲**不能修复**"单生产者单消费者 + 从不主动关闭"的泄漏，只是延迟阻塞。缓冲治的是"暂时性速率差"，不治"消费者根本没跑"。

**Q2：谁是关闭者？**
- 规范：**发送方关闭，接收方永不关闭**；多发送方时不要直接关，用额外信号 / `sync.WaitGroup` 协调。
- 口诀："发送负责 close，接收只管读；channel 有多个发送方时，谁都不该直接 close，用第三方协调。"

**Q3：`time.After` 和 `time.Timer` 有何区别？循环里用哪个？**
- `for { select { case <-time.After(time.Second): ... } }` 每次循环**新建 Timer**，GC 回收前会堆积，高频场景浪费资源。
- 应复用 `t := time.NewTimer(...)` + `t.Reset()`，或 `time.NewTicker`。
- 补充：Go 1.23 起 `time.After`/`Timer` 不再需要手动 Stop 也能被及时 GC（改进点），但复用仍是好习惯。

**Q4：如何用 channel 实现并发限流？**
```go
sem := make(chan struct{}, 10) // 最多 10 个并发
for _, job := range jobs {
    sem <- struct{}{}          // 获取令牌，满 10 则阻塞
    go func(j Job) {
        defer func() { <-sem }() // 释放
        handle(j)
    }(job)
}
```

---

## 四、map 运行时行为

### 4.1 概念对照

| 维度 | Java HashMap | Go map |
|------|--------------|--------|
| 底层 | 数组 + 链表 + 红黑树（>8 转树） | 数组 + **桶（bmap，每桶 8 个 kv）**，溢出桶链 |
| 扩容 | 2 倍，rehash | **翻倍渐进搬迁**（增量 resize） |
| 线程安全 | 否（用 ConcurrentHashMap） | **否，且直接 panic**（不是数据竞争静默错，而是 `fatal error: concurrent map writes`） |
| key 能否为 nil | 可以 | 可以放但**读不到**（哈希问题），value 可为 nil |
| 有序遍历 | 有 LinkedHashMap | **随机顺序**（故意打乱，防止依赖顺序） |

### 4.2 高频陷阱题

**Q1：并发读写 map 怎么办？**
- `sync.RWMutex` 包一层；或 `sync.Map`（适合读多写少 / key 集稳定）；或分片 map（参考 ConcurrentHashMap 思想）。
- 陷阱：Go 的 map 并发写是 **fatal error 直接崩进程**，比 Java 的数据竞争更"响亮"。Sweet 里 `atomic.Value` 存 map（整体替换而非原地改）就是并发安全读的一种手法——见 `registry/nacos` 快照。

**Q2：为什么 map 遍历是随机顺序？**
- 故意的，防止程序员写出依赖遍历顺序的代码。需要有序 → 取出 keys 排序，或用额外有序结构。

**Q3：map 的 key 有什么要求？**
- 必须是**可比较类型**（`==` 可用）。slice、map、func 不能做 key（不可比较）；struct 可以做 key，只要所有字段都可比较。
- 陷阱：NaN != NaN，用 `math.NaN()` 做 key 永远存进去取不出来。

**Q4：`delete` 后 map 内存会释放吗？容量会缩吗？**
- **不会自动缩容**。删除元素只清标记，桶和底层数组仍在。大量删除后要释放内存只能 `make` 新 map 重建。这是和 Java 直觉不同的点（Java clear 也不缩，但 put 少时不影响）。

**Q5：取 map 元素时 `v := m[k]` 和 `v, ok := m[k]` 区别？**
- 前者 key 不存在返回**零值**，无法区分"存了零值"和"没存"。判断存在性必须用 `, ok`。
- Java 的 `get` 返回 null，Go 值类型（如 `m[string]int`）取不到给的是 0 不是 null，容易误判。

**Q6：map 是引用类型吗？函数传参会拷贝吗？**
- map 变量是一个**指向 hmap 的指针**，传参传的是指针拷贝（多个引用指向同一底层结构）→ 函数内修改 map，外部可见。**这点像 Java 引用传递，不像 Go 值类型拷贝。**

---

## 五、slice 运行时行为

### 5.1 概念对照

slice = 三指针结构体：`{ 指向底层数组的指针 ptr, 长度 len, 容量 cap }`。类似 Java 对数组的一个视图，但可增长。

| 维度 | Java | Go |
|------|------|-----|
| 数组 | 定长，是值类型语义 | 数组 `[N]T` 是**值类型**（赋值整体拷贝！） |
| 动态数组 | `ArrayList` | `slice []T`（不是数组，是数组视图） |
| 扩容 | `Arrays.copyOf` 1.5 倍 | < 256（旧版 / 具体阈值随版本）约 2 倍，之后约 1.25 倍递减 |

### 5.2 高频陷阱题

**Q1：slice 作为参数传进函数，函数内 append 会影响外面吗？**
- **看情况**，这是最经典题：
  - 函数内**修改已有元素**（`s[0]=x`）→ 外部可见（共享底层数组）。
  - 函数内 **append 未超 cap** → 修改底层数组，但外部 len 不变，看不到新元素。
  - 函数内 **append 超 cap** → 触发扩容，底层数组换新，外部完全不受影响。
- 结论：**append 返回值必须接收** `s = append(s, x)`，别指望它原地生效。Java 的 `list.add()` 一定反映到外面，Go 不一定。

**Q2：slice 截断后共享底层数组有什么坑？**
```go
a := []int{1,2,3,4,5}
b := a[:2]
b[0] = 99   // a[0] 也变成 99！共享底层数组
```
- 要避免共享 → 用**完整切片表达式** `a[low:high:max]` 限制 cap，或 `copy`。
- 大坑：截取大 slice 的一小部分长期持有 → 整个底层大数组无法 GC（对应 Java substring JDK7 的同款泄漏，后来 Java 修了，Go 没修，靠开发者自觉）。

**Q3：`var s []int` 和 `s := []int{}` 区别？**
- 前者是 **nil slice**（`s == nil` true），后者是空 slice 非 nil。
- 陷阱：JSON 序列化时 `nil slice` → `null`，`[]int{}` → `[]`。判空用 `len(s)==0` 对两者都成立，但 `s == nil` 不等价。

**Q4：`make([]T, len)` vs `make([]T, 0, cap)`？**
- `make([]T, 5)`：len=cap=5，5 个零值元素，可直接 `s[0]=`。
- `make([]T, 0, 5)`：len=0，cap=5，只能 append，不能 `s[0]=`（越界）。
- Sweet 里 `make([]*regIntent, 0, len(n.registrations))` 就是后者——已知容量、用 append 填充，避免多次扩容。

**Q5：slice 里存指针 vs 存值？**
- `[]*T`：GC 要扫每个指针，且元素分散在堆；`[]T`：内存连续、缓存友好、GC 只看一个数组。默认用 `[]T`，除非需要原地共享/修改大元素。

---

## 六、fasthttp 与 HTTP 库生态

### 6.1 性能梯队

```
吞吐量（典型 benchmark，从低到高）：

net/http（标准库）
   ↑  Gin / Echo / Chi / net-http 系（都基于标准库，性能天花板在 net/http）
   ↑  fiber（基于 fasthttp，Express 风格 API）
   ↑  fasthttp（绕过 net/http，直接 TCP + 手写 HTTP 解析，对象池零分配）
```

### 6.2 net/http 系 vs fasthttp 本质区别

| 维度 | Gin（基于 net/http） | fasthttp |
|------|----------------------|----------|
| 底层 | `net/http` 的 `ServeHTTP` | **自己实现 HTTP 协议栈**，`RequestCtx` |
| 内存分配 | 每请求有分配 | `RequestCtx` 对象池复用，接近零分配 |
| HTTP/2 | ✅ 支持 | ❌ **不支持**（最大硬伤） |
| context.Context | 天然支持 | 原生不集成（有适配方案） |
| 标准库中间件生态 | 通用、海量 | 独立生态，`net/http` 中间件不兼容 |
| API 风格 | `func(w http.ResponseWriter, r *http.Request)` | `func(ctx *fasthttp.RequestCtx) error` |

**fasthttp 为什么快**：
1. 复用 `RequestCtx`（对象池），减少 GC 压力和分配。
2. 自己解析 HTTP，跳过 `net/http` 的抽象层和每连接 goroutine。
3. 更激进的 buffer 管理。

**代价**：不支持 HTTP/2、不能直接用 `net/http` 生态（pprof、中间件、httptest 等都要换）、`RequestCtx` 复用带来的**异步陷阱**（handler 返回后 ctx 被回收，goroutine 里继续用 ctx 会拿到脏数据——必须 `ctx.SetDone()` 或拷贝）。

### 6.3 面试标准答法

> "纯吞吐量 fasthttp / fiber 最高，因为绕过 `net/http`、用对象池做到近零分配。但它不支持 HTTP/2、生态不兼容标准库。**工程上 Gin 是性能与生态的平衡点**。真要极致性能我会先看瓶颈在哪——多数服务瓶颈在 DB/下游调用，不是 HTTP 框架本身。"

**关键**：体现"选型看场景"，而非"哪个最快用哪个"。

### 6.4 高频陷阱题

**Q1：Gin 比 net/http 快很多吗？**
- 路由匹配（Gin 用 radix tree）确实比 `net/http` 的线性匹配快，但一旦进入业务 I/O，差距被 I/O 淹没。**框架层那点开销通常不是瓶颈。**

**Q2：fasthttp 的 handler 里能不能 `go func()` 异步处理请求后再用 ctx？**
- **不能直接用**。handler 返回后 `RequestCtx` 被放回对象池复用，异步 goroutine 再访问 = 数据竞争 + 脏读。要么同步返回，要么 `ctx.SetDone()` 阻止回收，要么把需要的数据拷贝出来。这是 fasthttp 最经典的坑。

**Q3：为什么 fasthttp 不支持 HTTP/2？**
- HTTP/2 是多路复用二进制帧协议，和 HTTP/1.1 的文本请求-响应模型完全不同。fasthttp 的整个 API（RequestCtx 一对一）围绕 HTTP/1.1 设计，加 HTTP/2 等于重写。这也是它在需要 HTTP/2/gRPC 的场景被排除的原因。

**Q4：那你的 Sweet 项目走 gRPC，属于哪条路线？**
- gRPC 基于 **HTTP/2**，和 fasthttp 恰好相反——它要的就是 HTTP/2 的多路复用 + 头部压缩 + 二进制 protobuf。所以 Sweet 用 `google.golang.org/grpc`（底层 net/http2），而非追求 HTTP/1.1 吞吐量的 fasthttp。选型跟着协议需求走。

---

## 七、一页纸速记表

| 主题 | 一句话记死 |
|------|-----------|
| GMP | G 是任务、M 是线程、P 是上下文；G 阻塞时 M 让出、P 换 M 继续跑 |
| 抢占 | Go 1.14 起信号异步抢占，`for{}` 死循环不再饿死别人 |
| panic | 一个 goroutine panic → 整个进程崩，除非同层 defer recover |
| GC | 三色 + 混合写屏障，**无分代、无压缩**，靠 GOGC（堆翻倍）触发 |
| 逃逸 | 决定栈还是堆；返回指针 / 放 interface / 闭包捕获 → 逃逸到堆 |
| sync.Pool | 会被 GC 清空，不是连接池 |
| channel | **永不扩容**；nil 收发死锁；重复 close / 向 closed 发送 → panic |
| channel 关闭 | 发送方 close，接收方永不；多发送方用第三方协调 |
| map | 并发写 = fatal error 崩；遍历随机；delete 不缩容；是引用语义 |
| slice | 三指针 `{ptr,len,cap}`；append 必须接收返回值；截断共享底层数组有泄漏坑 |
| fasthttp | 最快但**不支持 HTTP/2**、生态不兼容；RequestCtx 不能跨 goroutine 用 |
| 选型 | 追求吞吐 → fasthttp；要 HTTP/2/gRPC → grpc；要生态+够用 → Gin |

---

### 面试讲述优先级（结合本项目）

1. **能讲透 GMP + 抢占 + panic 传播**：区分"会调 API"和"懂运行时"。
2. **channel 背压 + 无锁 atomic**：直接举 Sweet `pushes chan Push 64` 和 `select/default` 丢弃。
3. **GC 逃逸分析 + 对象复用**：Java 背景的人讲清逃逸分析尤其加分。
4. **HTTP 选型看场景**：fasthttp vs Gin vs gRPC 的取舍，落到 Sweet 为什么用 gRPC。
