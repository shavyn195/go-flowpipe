# go-flowpipe

> 一个独立、轻量、可嵌入的 Go 语言 DAG 工作流引擎。

[![Go Version](https://img.shields.io/badge/Go-1.21+-00ADD8?logo=go)](https://golang.org)
[![License](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

`go-flowpipe` 是一个用 Go 编写的独立 DAG 工作流引擎。它不依赖任何外部服务（数据库、消息队列、容器编排、对象存储），仅用一个外部依赖（`golang.org/x/sync`）即可嵌入到任何 Go 程序中，也可作为命令行工具独立使用。

## 设计理念

- **独立**：零外部依赖、零运维成本。一个二进制即可运行。
- **可嵌入**：Functional Options API，无配置文件、无 builder 链。
- **可观察**：每个节点的输入、输出、QoS、原始日志、Code 内容全部可见。
- **跨平台**：自动处理 Python/Shell 命令兼容（Windows 上的 python3 stub、bash→sh 自动降级）。
- **可扩展**：通过接口（NodeExecutor / Storage / StatusReporter）接入 K8s、S3、SSE 等后端。

## ✨ 核心特性

### 1. DAG 拓扑调度
- Kahn 算法解析依赖关系、自动检测循环
- errgroup 并行执行同层无关节点
- 信号量死锁规避（节点等待依赖时主动释放并发槽位）
- 快速失败（failfast）：任一节点失败立即取消所有正在运行的节点

### 2. 执行去重
基于 FunctionID + 参数值的 SHA256 哈希，同一工作流中相同服务+相同参数的调用只执行一次，下游节点复用结果。

### 3. 参数类型系统（8 种）
| 类型 | 说明 |
|---|---|
| `string` | 字符串 |
| `number` | 数字（int/float 自动适配） |
| `boolean` | 布尔 |
| `options` | 单选下拉 |
| `multiOptions` | 多选 |
| `file` | 文件引用（不传字节，只传路径/BinaryData） |
| `json` | JSON 结构化数据 |
| `collection` | 嵌套参数集合 |

支持 `displayRules`（show/hide 条件显示，11 种操作符）和 `minValue/maxValue/pattern/maxLength/JSONSchema` 等校验。

### 4. 数据流模型（仿 n8n Items 双通道）
```go
type Item struct {
    JSON   map[string]interface{}   // 轻量结构化数据
    Binary map[string]*BinaryData   // 文件引用（不传字节）
}
```
- 大文件只传 BinaryData 引用（FileName、MimeType、Path）
- 小数据直接放 JSON 字段
- Code 节点之间通过 stdin 自动传递上游 fromEdge 参数

### 5. Code 节点（内嵌代码）
无需 metadata.json，直接在工作流 JSON 中写代码：
- 支持 Python / Node.js / Go / Shell 四种语言
- 跨平台：Windows 上自动绕过 WindowsApps 的 python3 stub，bash→sh 自动降级
- 上游 `fromEdge` 参数自动通过 stdin 传入

### 6. 完整的执行可见性
每个节点执行结果包含以下字段，CLI 输出时全部展示：
- **QoS**：success / responseTime / throughput / dataSizeIn / dataSizeOut
- **Duration**：执行耗时
- **InputData**：输入数据快照（fromEdge 注入的值）
- **Items**：n8n 式双通道数据（JSON + Binary）
- **Outputs**：命名输出（stdout 等）
- **OutputMetadata**：输出文件元数据（路径、MIME、大小）
- **RawOutput**：命令原始 stdout/stderr
- **CodeContent / CodeLanguage**：Code 节点的代码内容和语言
- **ServiceID / TaskName**：服务标识

### 7. 扩展点
- `NodeExecutor` 接口：Local（默认）/ K8s / Docker / 远程 HTTP
- `Storage` 接口：本地（contrib 提供）/ S3 / OSS / MinIO
- `StatusReporter` 接口：SSE 推送 / 日志收集 / 进度监控
- `EventBus`：内存事件发布订阅

## 📦 安装

### CLI 工具
```bash
git clone https://github.com/shavyn195/go-flowpipe.git
cd go-flowpipe
go build -o flowpipe ./cmd/flowpipe
```

### 作为库嵌入
```bash
go get github.com/shavyn195/go-flowpipe/pkg/workflow
```

## 🚀 快速开始

### CLI 用法

```bash
# 运行工作流
flowpipe run --workflow workflow.json --base-dir ./services --verbose

# 干跑（只打印命令，不执行）
flowpipe run --workflow workflow.json --dry-run

# 仅校验工作流定义
flowpipe validate --workflow workflow.json

# 查看版本
flowpipe version
```

### 示例：Code 节点链式数据流
见 [examples/basic/workflow.json](examples/basic/workflow.json)：

```
greet (print "Hello, flowpipe!")
   ↓ stdout
upper (stdin → upper())
   ↓ stdout
exclaim (stdin → + "!!!")
```

运行结果：
```
=== Execution Result ===
Workflow:    basic-pipeline
Status:      completed
Nodes:       3 total, 0 failed

Node results:
  - greet:
      success:      true
      duration:     259.3231ms
      qos:          success=true responseTime=0.00ms throughput=0B/s dataSizeIn=0 dataSizeOut=0
      codeLanguage: python
      code:         print('Hello, flowpipe!')
      output.stdout: Hello, flowpipe!
  - upper:
      success:      true
      duration:     160.7501ms
      codeLanguage: python
      code:         import sys \n data = sys.stdin.read().strip() \n print(data.upper())
      inputData:    [Hello, flowpipe!]
      output.stdout: HELLO, FLOWPIPE!
  - exclaim:
      success:      true
      duration:     134.9033ms
      codeLanguage: python
      code:         import sys \n data = sys.stdin.read().strip() \n print(data + '!!!')
      inputData:    [HELLO, FLOWPIPE!]
      output.stdout: HELLO, FLOWPIPE!!!!
```

### 示例：JSON 数据流处理
见 [examples/file-pipeline/workflow.json](examples/file-pipeline/workflow.json)：

```
generate (输出 3 条学生记录 JSON)
   ↓ stdout
filter (过滤 score >= 85)
   ↓ stdout
format (格式化为报告)
```

### 库 API 用法

```go
package main

import (
    "context"
    "log"

    "github.com/shavyn195/go-flowpipe/pkg/workflow"
)

func main() {
    eng := workflow.New(
        workflow.WithBaseDir("./services"),
        workflow.WithConcurrency(4),
        workflow.WithVerbose(true),
    )

    result, err := eng.ExecuteFile(context.Background(), "workflow.json")
    if err != nil {
        log.Fatalf("workflow failed: %v", err)
    }

    log.Printf("status=%s, duration=%v", result.Status(), result.Duration())
    for nodeID, nr := range result.AllNodeResults() {
        log.Printf("  node %s: success=%v duration=%v", nodeID, nr.QoS.Success, nr.Duration)
        log.Printf("    stdout: %v", nr.Outputs["stdout"])
    }
}
```

## 📐 工作流定义

```json
{
  "version": "2.0",
  "name": "etl-pipeline",
  "nodes": [
    {
      "id": "extract",
      "name": "Extract Data",
      "nodeType": "CODE",
      "functionId": "code",
      "params": [
        {
          "name": "language",
          "type": "options",
          "value": "python",
          "options": [{"name": "Python", "value": "python"}]
        },
        {
          "name": "code",
          "type": "json",
          "value": "import json\nprint(json.dumps([{'id': 1, 'value': 42}]))"
        }
      ],
      "outputs": [
        {"name": "stdout", "type": "string"}
      ],
      "timeout": 300,
      "retryCount": 2,
      "retryDelay": 10
    },
    {
      "id": "transform",
      "name": "Transform",
      "nodeType": "CODE",
      "functionId": "code",
      "params": [
        {"name": "language", "type": "options", "value": "python",
         "options": [{"name": "Python", "value": "python"}]},
        {"name": "code", "type": "json",
         "value": "import sys, json\ndata = json.loads(sys.stdin.read())\nprint(json.dumps([x['value']*2 for x in data]))"},
        {"name": "input", "type": "json", "fromEdge": true, "required": true}
      ]
    }
  ],
  "edges": [
    {
      "source": "extract",
      "target": "transform",
      "sourceOutput": "stdout",
      "targetInput": "input"
    }
  ]
}
```

### 节点类型

| nodeType | 说明 |
|---|---|
| `CODE` | 内嵌代码节点（Python/Node/Go/Shell），无需 metadata.json |
| `SERVICE` | 服务节点，执行 baseDir 下带 metadata.json 的可执行程序 |

### 边（Edge）字段

| 字段 | 说明 |
|---|---|
| `source` / `target` | 源节点、目标节点 ID |
| `sourceOutput` | 源节点输出名（V1.0 兼容，等价于 sourceKey/outputPort） |
| `targetInput` | 目标节点参数名（V1.0 兼容，等价于 targetParam） |
| `sourceKey` / `outputPort` | V2.0 字段，优先级高于 sourceOutput |
| `targetParam` | V2.0 字段，优先级高于 targetInput |

## 🏗️ 架构

```
┌─────────────────────────────────────────────────────────────┐
│                      go-flowpipe                             │
├─────────────────────────────────────────────────────────────┤
│  cmd/flowpipe/       CLI 入口（run / validate / version）    │
├─────────────────────────────────────────────────────────────┤
│  pkg/workflow/       公共 API（供外部库 import）              │
├─────────────────────────────────────────────────────────────┤
│  internal/                                                   │
│  ├── engine/         DAG 引擎核心                            │
│  │   ├── engine.go          Functional Options + Execute     │
│  │   ├── graph.go           Kahn 拓扑 + 环检测                │
│  │   ├── scheduler.go       errgroup 并行调度                 │
│  │   ├── concurrency.go     信号量 + 死锁规避                 │
│  │   ├── hash.go            执行去重（SHA256）                │
│  │   ├── inject.go          上游输出注入下游参数              │
│  │   ├── executor.go        NodeExecutor 策略模式            │
│  │   ├── result.go          结果与状态上报                    │
│  │   └── compat.go          跨平台 Python/Shell 兼容         │
│  ├── param/          参数类型系统（8种类型 + displayRules）   │
│  ├── runner/         命令执行器（模板替换 + 参数构建）        │
│  │   └── compat.go          跨平台命令兼容                    │
│  ├── event/          事件总线（SSE / 日志 / 进度监控）        │
│  └── storage/        存储接口抽象                            │
├─────────────────────────────────────────────────────────────┤
│  contrib/                                                    │
│  └── storage-local/  本地文件系统存储实现                    │
├─────────────────────────────────────────────────────────────┤
│  examples/                                                   │
│  ├── basic/          Code 节点链式数据流示例                 │
│  └── file-pipeline/  JSON 数据流处理示例                     │
└─────────────────────────────────────────────────────────────┘
```

### 执行流程

```
   workflow.json
        │
        ▼
   NewDAGGraph()  ── 检测环 ── 计算拓扑序
        │
        ▼
┌──────────────────┐    errgroup 并行
│ scheduleAndExecute│ ◄─────────────────┐
└─────────┬────────┘                    │
          │                             │
          ▼                             │
   ┌─────────────┐    去重检查          │
   │ startNode   │ ─── hash.go ──┐     │
   │ Execution   │               │     │
   └──────┬──────┘               │     │
          │                      │     │
          ▼                      │     │
   ┌─────────────┐ 释放槽位       │     │
   │injectEdgeData│ ◄────────────┘     │
   │  (上游→下游) │                    │
   └──────┬──────┘                     │
          │                            │
          ▼                            │
   ┌─────────────┐                     │
   │ executeNode │ ──► NodeExecutor    │
   │             │     (Local/K8s/...) │
   └──────┬──────┘                     │
          │                            │
          ▼                            │
   ┌─────────────┐                     │
   │ NodeResult  │ ─── 存入 map ───────┘
   │  (Items/QoS)│
   └─────────────┘
```

## 🎯 设计哲学

### 1. Functional Options（配置即代码）

```go
e := engine.NewDAGEngine(
    engine.WithConcurrency(4),
    engine.WithGlobalTimeout(30*time.Minute),
    engine.WithFailfast(false),
    engine.WithEnvPrefix("APP_"),       // 注入 APP_INPUT_DIR 等环境变量
    engine.WithVerbose(true),
)
```

### 2. 信号量死锁规避

当节点 A 持有并发槽位、等待依赖 B/C 完成时，必须先释放槽位：

```go
// 错误写法：A 持有槽位等 B，B 没槽位 → 死锁
acquire()
waitForDeps()  // ❌

// go-flowpipe 写法：等待前释放，等待后重新获取
release := releaseConcurrency()  // ✅
waitForDeps()
release()
```

### 3. 执行去重（SHA256）

同一工作流中，多个节点调用同一服务+相同参数，只执行一次：

```go
hash := sha256(functionID + paramValues)
if existing, ok := hashes[hash]; ok {
    wait(existing)  // 复用结果
    return
}
```

### 4. Items 双通道数据流

```go
type Item struct {
    JSON   map[string]interface{}   // 轻量结构化数据
    Binary map[string]*BinaryData   // 文件引用（不传字节）
}
```

大文件只传 BinaryData 引用（FileName / MimeType / Path / Size），小数据直接放 JSON 字段，零拷贝。

## 🔧 配置选项

| Option | 默认值 | 说明 |
|---|---|---|
| `WithBaseDir` | `"."` | 服务根目录（services/ 的父目录） |
| `WithConcurrency` | `0` (无限) | 最大并发节点数 |
| `WithGlobalTimeout` | `2h` | 全局执行超时 |
| `WithFailfast` | `true` | 节点失败是否立即取消所有 |
| `WithDryRun` | `false` | 干跑模式，只打印命令 |
| `WithVerbose` | `false` | 详细日志 |
| `WithEnvPrefix` | `"WORKFLOW_"` | 注入环境变量前缀 |
| `WithDefaultBucket` | `"workflow-data"` | 默认存储桶 |
| `WithReporter` | `nil` | 状态上报器 |
| `WithNodeExecutor` | `LocalNodeExecutor` | 节点执行器 |

## 🧪 测试

```bash
go test ./... -v
go vet ./...
```

当前测试覆盖：
- ✅ 引擎创建与默认值
- ✅ Functional Options 注入
- ✅ DAG 图构建与环检测
- ✅ 拓扑排序
- ✅ 就绪节点调度
- ✅ 并发信号量
- ✅ 执行去重哈希
- ✅ NodeResult.GetOutput

## 📚 关键概念

| 概念 | 说明 |
|---|---|
| **DAGNode** | 工作流中的一个节点，包含 FunctionID、参数、超时配置 |
| **DAGEdge** | 节点间的数据流，source.output → target.input |
| **NodeParam** | 参数定义，含类型、校验、displayRules |
| **Item** | 节点输出最小单元（JSON + Binary 双通道） |
| **NodeExecutor** | 节点执行策略（Local / K8s / 自定义） |
| **StatusReporter** | 执行事件上报接口（SSE / 日志） |
| **NodeQoS** | 节点执行质量统计（success/responseTime/throughput/dataSize） |

## 📦 依赖

仅一个外部依赖：
- `golang.org/x/sync v0.6.0` —— 用于 errgroup 并行调度

标准库覆盖：context / encoding/json / os/exec / sync / crypto/sha256 / time / fmt / log / path/filepath / regexp / sort / strings / strconv

## 📖 路线图

- [ ] HTTP API Server（RESTful 接口）
- [ ] Web UI 画布编辑器
- [ ] K8s NodeExecutor
- [ ] Docker NodeExecutor
- [ ] 更多 contrib 实现（S3 / OSS / MinIO）
- [ ] 工作流版本管理与回放
- [ ] 节点超时自适应（基于历史 QoS）
- [ ] 工作流模板库

## 📄 License

MIT
