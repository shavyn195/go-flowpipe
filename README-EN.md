# go-flowpipe

> A standalone, lightweight, embeddable DAG workflow engine written in Go.

[![Go Version](https://img.shields.io/badge/Go-1.21+-00ADD8?logo=go)](https://golang.org)
[![License](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

`go-flowpipe` is a standalone DAG workflow engine written in Go. It does not depend on any external services (databases, message queues, container orchestration, object storage). With only a single external dependency (`golang.org/x/sync`), it can be embedded into any Go program or used as a standalone CLI tool.

## Design Philosophy

- **Standalone**: Zero external dependencies, zero ops cost. A single binary is all you need.
- **Embeddable**: Functional Options API, no config files, no builder chains.
- **Observable**: Every node's input, output, QoS, raw logs, and Code content are fully visible.
- **Cross-platform**: Automatic Python/Shell command compatibility (python3 stub bypass on Windows, bash→sh auto-fallback).
- **Extensible**: Plug into K8s, S3, SSE and other backends via interfaces (NodeExecutor / Storage / StatusReporter).

## Core Features

### 1. DAG Topological Scheduling
- Kahn's algorithm resolves dependencies and auto-detects cycles
- errgroup parallel execution of independent nodes in the same layer
- Semaphore deadlock avoidance (nodes proactively release concurrency slots while waiting on dependencies)
- Fail-fast: any node failure immediately cancels all running nodes

### 2. Execution Deduplication
Based on SHA256 hash of FunctionID + parameter values. Within the same workflow, identical service calls with identical parameters execute only once; downstream nodes reuse the result.

### 3. Parameter Type System (8 types)
| Type | Description |
|---|---|
| `string` | String |
| `number` | Number (auto-adapts int/float) |
| `boolean` | Boolean |
| `options` | Single-select dropdown |
| `multiOptions` | Multi-select |
| `file` | File reference (passes path/BinaryData, not bytes) |
| `json` | JSON structured data |
| `collection` | Nested parameter group |

Supports `displayRules` (show/hide conditional display, 11 operators) and validation constraints like `minValue/maxValue/pattern/maxLength/JSONSchema`.

### 4. Data Flow Model (n8n-style Items dual-channel)
```go
type Item struct {
    JSON   map[string]interface{}   // lightweight structured data
    Binary map[string]*BinaryData   // file references (no bytes)
}
```
- Large files are passed as BinaryData references only (FileName, MimeType, Path)
- Small data goes directly into the JSON field
- Code nodes automatically receive upstream fromEdge parameters via stdin

### 5. Code Nodes (Inline Code)
No metadata.json needed — write code directly in the workflow JSON:
- Supports Python / Node.js / Go / Shell
- Cross-platform: auto-bypasses WindowsApps python3 stub on Windows, bash→sh fallback
- Upstream `fromEdge` parameters are automatically piped via stdin

### 6. Full Execution Visibility
Each node's execution result contains the following fields, all displayed in CLI output:
- **QoS**: success / responseTime / throughput / dataSizeIn / dataSizeOut
- **Duration**: execution time
- **InputData**: input data snapshot (fromEdge injected values)
- **Items**: n8n-style dual-channel data (JSON + Binary)
- **Outputs**: named outputs (stdout, etc.)
- **OutputMetadata**: output file metadata (path, MIME, size)
- **RawOutput**: raw command stdout/stderr
- **CodeContent / CodeLanguage**: Code node's source and language
- **ServiceID / TaskName**: service identifiers

### 7. Extension Points
- `NodeExecutor` interface: Local (default) / K8s / Docker / remote HTTP
- `Storage` interface: local (contrib provided) / S3 / OSS / MinIO
- `StatusReporter` interface: SSE push / log collection / progress monitoring
- `EventBus`: in-memory event pub/sub

## Installation

### CLI Tool
```bash
git clone https://github.com/shavyn195/go-flowpipe.git
cd go-flowpipe
go build -o flowpipe ./cmd/flowpipe
```

### As a Library
```bash
go get github.com/shavyn195/go-flowpipe/pkg/workflow
```

## Quick Start

### CLI Usage

```bash
# Run a workflow
flowpipe run --workflow workflow.json --base-dir ./services --verbose

# Dry run (print commands only, no execution)
flowpipe run --workflow workflow.json --dry-run

# Validate workflow definition only
flowpipe validate --workflow workflow.json

# Show version
flowpipe version
```

### Example: Code Node Chained Data Flow
See [examples/basic/workflow.json](examples/basic/workflow.json):

```
greet (print "Hello, flowpipe!")
   ↓ stdout
upper (stdin → upper())
   ↓ stdout
exclaim (stdin → + "!!!")
```

Sample output:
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

### Example: JSON Data Flow Processing
See [examples/file-pipeline/workflow.json](examples/file-pipeline/workflow.json):

```
generate (output 3 student records as JSON)
   ↓ stdout
filter (filter score >= 85)
   ↓ stdout
format (format as report)
```

### Library API Usage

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

## Workflow Definition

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

### Node Types

| nodeType | Description |
|---|---|
| `CODE` | Inline code node (Python/Node/Go/Shell), no metadata.json required |
| `SERVICE` | Service node, executes a program with metadata.json under baseDir |

### Edge Fields

| Field | Description |
|---|---|
| `source` / `target` | Source node, target node ID |
| `sourceOutput` | Source node output name (V1.0 compatible, equivalent to sourceKey/outputPort) |
| `targetInput` | Target node parameter name (V1.0 compatible, equivalent to targetParam) |
| `sourceKey` / `outputPort` | V2.0 fields, take priority over sourceOutput |
| `targetParam` | V2.0 field, takes priority over targetInput |

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                      go-flowpipe                             │
├─────────────────────────────────────────────────────────────┤
│  cmd/flowpipe/       CLI entry (run / validate / version)    │
├─────────────────────────────────────────────────────────────┤
│  pkg/workflow/       Public API (for external import)        │
├─────────────────────────────────────────────────────────────┤
│  internal/                                                   │
│  ├── engine/         DAG engine core                        │
│  │   ├── engine.go          Functional Options + Execute     │
│  │   ├── graph.go           Kahn topo sort + cycle detection │
│  │   ├── scheduler.go       errgroup parallel scheduling     │
│  │   ├── concurrency.go     Semaphore + deadlock avoidance   │
│  │   ├── hash.go            Execution dedup (SHA256)         │
│  │   ├── inject.go          Upstream output → downstream param │
│  │   ├── executor.go        NodeExecutor strategy pattern    │
│  │   ├── result.go          Results & status reporting       │
│  │   └── compat.go          Cross-platform Python/Shell      │
│  ├── param/          Parameter type system (8 types + rules) │
│  ├── runner/         Command executor (template + args)      │
│  │   └── compat.go          Cross-platform command compat    │
│  ├── event/          Event bus (SSE / logs / progress)       │
│  └── storage/        Storage interface abstraction           │
├─────────────────────────────────────────────────────────────┤
│  contrib/                                                    │
│  └── storage-local/  Local filesystem storage implementation │
├─────────────────────────────────────────────────────────────┤
│  examples/                                                   │
│  ├── basic/          Code node chained data flow example     │
│  └── file-pipeline/  JSON data flow processing example       │
└─────────────────────────────────────────────────────────────┘
```

### Execution Flow

```
   workflow.json
        │
        ▼
   NewDAGGraph()  ── detect cycles ── compute topo order
        │
        ▼
┌──────────────────┐    errgroup parallel
│ scheduleAndExecute│ ◄─────────────────┐
└─────────┬────────┘                    │
          │                             │
          ▼                             │
   ┌─────────────┐    dedup check       │
   │ startNode   │ ─── hash.go ──┐     │
   │ Execution   │               │     │
   └──────┬──────┘               │     │
          │                      │     │
          ▼                      │     │
   ┌─────────────┐ release slot   │     │
   │injectEdgeData│ ◄────────────┘     │
   │  (upstream→downstream)             │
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
   │ NodeResult  │ ─── store in map ───┘
   │  (Items/QoS)│
   └─────────────┘
```

## Design Principles

### 1. Functional Options (Configuration as Code)

```go
e := engine.NewDAGEngine(
    engine.WithConcurrency(4),
    engine.WithGlobalTimeout(30*time.Minute),
    engine.WithFailfast(false),
    engine.WithEnvPrefix("APP_"),       // inject APP_INPUT_DIR etc.
    engine.WithVerbose(true),
)
```

### 2. Semaphore Deadlock Avoidance

When node A holds a concurrency slot and waits for dependencies B/C, it must release the slot first:

```go
// Wrong: A holds slot waiting for B, B has no slot → deadlock
acquire()
waitForDeps()  // ❌

// go-flowpipe way: release before waiting, reacquire after
release := releaseConcurrency()  // ✅
waitForDeps()
release()
```

### 3. Execution Deduplication (SHA256)

Within the same workflow, multiple nodes calling the same service with the same parameters execute only once:

```go
hash := sha256(functionID + paramValues)
if existing, ok := hashes[hash]; ok {
    wait(existing)  // reuse result
    return
}
```

### 4. Items Dual-Channel Data Flow

```go
type Item struct {
    JSON   map[string]interface{}   // lightweight structured data
    Binary map[string]*BinaryData   // file references (no bytes)
}
```

Large files pass only BinaryData references (FileName / MimeType / Path / Size); small data goes directly into the JSON field — zero copy.

## Configuration Options

| Option | Default | Description |
|---|---|---|
| `WithBaseDir` | `"."` | Service root directory (parent of services/) |
| `WithConcurrency` | `0` (unlimited) | Max concurrent nodes |
| `WithGlobalTimeout` | `2h` | Global execution timeout |
| `WithFailfast` | `true` | Cancel all on node failure |
| `WithDryRun` | `false` | Dry run mode, print commands only |
| `WithVerbose` | `false` | Verbose logging |
| `WithEnvPrefix` | `"WORKFLOW_"` | Injected env var prefix |
| `WithDefaultBucket` | `"workflow-data"` | Default storage bucket |
| `WithReporter` | `nil` | Status reporter |
| `WithNodeExecutor` | `LocalNodeExecutor` | Node executor |

## Testing

```bash
go test ./... -v
go vet ./...
```

Current test coverage:
- Engine creation and defaults
- Functional Options injection
- DAG graph construction and cycle detection
- Topological sorting
- Ready-node scheduling
- Concurrency semaphore
- Execution deduplication hashing
- NodeResult.GetOutput

## Key Concepts

| Concept | Description |
|---|---|
| **DAGNode** | A node in the workflow, containing FunctionID, params, timeout config |
| **DAGEdge** | Data flow between nodes, source.output → target.input |
| **NodeParam** | Parameter definition with type, validation, displayRules |
| **Item** | Minimal output unit (JSON + Binary dual-channel) |
| **NodeExecutor** | Node execution strategy (Local / K8s / custom) |
| **StatusReporter** | Execution event reporting interface (SSE / logs) |
| **NodeQoS** | Node execution quality metrics (success/responseTime/throughput/dataSize) |

## Dependencies

Only one external dependency:
- `golang.org/x/sync v0.6.0` — for errgroup parallel scheduling

Standard library coverage: context / encoding/json / os/exec / sync / crypto/sha256 / time / fmt / log / path/filepath / regexp / sort / strings / strconv

## Roadmap

- [ ] HTTP API Server (RESTful interface)
- [ ] Web UI canvas editor
- [ ] K8s NodeExecutor
- [ ] Docker NodeExecutor
- [ ] More contrib implementations (S3 / OSS / MinIO)
- [ ] Workflow versioning and replay
- [ ] Adaptive node timeout (based on historical QoS)
- [ ] Workflow template library

## License

MIT
