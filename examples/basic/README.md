# flowpipe basic example

一个最小可运行的工作流示例，演示三件事：
1. **服务节点**：调用 shell 服务（echo / upper）
2. **数据传递**：上游 stdout 通过 DAGEdge 注入到下游参数
3. **Code 节点**：内嵌 Python 代码（无需 metadata.json）

## 运行

```bash
# 在 goworkflow 根目录下
cd examples/basic

# 干跑（只打印命令，不执行）
../../flowpipe run --workflow workflow.json --base-dir . --dry-run --verbose

# 实际运行
../../flowpipe run --workflow workflow.json --base-dir . --verbose

# 仅校验
../../flowpipe validate --workflow workflow.json
```

## 目录结构

```
basic/
├── workflow.json              # 工作流定义（3 个节点 + 2 条边）
└── services/
    ├── echo/
    │   ├── metadata.json      # 服务元数据
    │   └── run.sh             # 服务脚本
    └── upper/
        ├── metadata.json
        └── run.sh
```

## 工作流说明

```
[start: echo] → [upper: Uppercase] → [code: Add Exclamation]
   "Hello, flowpipe!"     "HELLO, FLOWPIPE!"    "HELLO, FLOWPIPE!!!"
```

- `start` 节点调用 echo 服务，打印 "Hello, flowpipe!"
- `upper` 节点接收上游输出，转大写
- `code` 节点内嵌 Python 代码，给字符串加上 "!!!"
