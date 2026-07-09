package engine

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/shavyn195/go-flowpipe/internal/event"
	"github.com/shavyn195/go-flowpipe/internal/param"
	"github.com/shavyn195/go-flowpipe/internal/runner"
)

// NodeExecutor 节点执行器接口（策略模式）。
// 引擎不直接执行命令，而是委托给 NodeExecutor。
// 新增执行环境（K8s / Docker / 远程 HTTP）只需实现此接口。
type NodeExecutor interface {
	ExecuteNode(ctx context.Context, node *param.DAGNode) (*NodeResult, error)
}

// LocalNodeExecutor 本地进程执行器（默认实现）。
// 通过 runner.RunCommand 在本地执行服务命令。
type LocalNodeExecutor struct {
	BaseDir       string            // 服务基础目录
	DryRun        bool              // 干跑模式
	Verbose       bool              // 详细日志
	EnvPrefix     string            // 环境变量前缀（默认 WORKFLOW_）
	DefaultBucket string            // 默认存储桶
	ExecutionID   string            // 执行 ID
	Storage       StorageDownloader // 可选：存储后端（用于下载 file 参数引用的远程文件）
}

// StorageDownloader 存储下载接口（避免循环导入 storage 包）
type StorageDownloader interface {
	Download(ctx context.Context, bucket, key string) ([]byte, error)
}

// ExecuteNode 执行单个节点
func (ex *LocalNodeExecutor) ExecuteNode(ctx context.Context, node *param.DAGNode) (*NodeResult, error) {
	startedAt := time.Now()

	result := &NodeResult{
		NodeID:    node.ID,
		ServiceID: node.FunctionID,
	}

	// 处理 Code 节点（直接运行内嵌代码）
	if node.NodeType == param.NodeTypeCode || node.FunctionID == "code" {
		return ex.executeCodeNode(ctx, node, result, startedAt)
	}

	// 加载服务元数据
	metadata, err := runner.LoadServiceMetadata(ex.BaseDir, node.FunctionID)
	if err != nil {
		return result, fmt.Errorf("load metadata: %w", err)
	}

	// 准备服务输入/输出目录
	serviceDir := filepath.Join(ex.BaseDir, "services", node.FunctionID)
	inputDir := filepath.Join(serviceDir, "input")
	outputDir := filepath.Join(serviceDir, "output")
	_ = os.MkdirAll(inputDir, 0o755)
	_ = os.MkdirAll(outputDir, 0o755)

	// 可选：下载 file 参数引用的远程文件到 inputDir
	if ex.Storage != nil {
		if err := ex.downloadFileParams(ctx, node, inputDir); err != nil {
			if ex.Verbose {
				log.Printf("[executor] node %s: download file params failed: %v", node.ID, err)
			}
			// 不返回错误：file 参数可能引用本地路径，下载失败不阻塞
		}
	}

	// 构建命令参数
	cmdArgs, err := param.BuildCommandArgs(node.Params)
	if err != nil {
		return result, fmt.Errorf("build command args: %w", err)
	}

	// 执行命令
	cfg := runner.RunConfig{
		Metadata:  metadata,
		Args:      cmdArgs,
		BaseDir:   ex.BaseDir,
		ServiceID: node.FunctionID,
		DryRun:    ex.DryRun,
		NodeID:    node.ID,
		Verbose:   ex.Verbose,
	}

	output, err := runner.RunCommand(ctx, cfg)
	result.RawOutput = output
	result.Duration = time.Since(startedAt)

	if err != nil {
		return result, err
	}

	// 解析输出（默认解析为 JSON）
	result.Items = parseOutputItems(output)
	result.Outputs = map[string]interface{}{
		"stdout": output,
	}

	return result, nil
}

// executeCodeNode 执行 Code 节点（内嵌代码，无需 metadata.json）。
// 上游通过 fromEdge 参数注入的数据，会通过 stdin 传递给子进程。
func (ex *LocalNodeExecutor) executeCodeNode(ctx context.Context, node *param.DAGNode, result *NodeResult, startedAt time.Time) (*NodeResult, error) {
	language := "python"
	code := ""

	// 收集 fromEdge 参数的值，作为 stdin 输入传给子进程
	var stdinInputs []string

	for _, p := range node.Params {
		switch p.Name {
		case "language":
			if v, ok := p.Value.(string); ok {
				language = v
			}
		case "code":
			if v, ok := p.Value.(string); ok {
				code = v
			}
		default:
			// 其他参数：如果来自边注入，收集为 stdin 输入
			if p.FromEdge {
				val := p.Value
				if val == nil {
					val = p.Default
				}
				if val != nil {
					stdinInputs = append(stdinInputs, fmt.Sprintf("%v", val))
				}
			}
		}
	}

	result.CodeContent = code
	result.CodeLanguage = language

	// 保存输入数据快照（便于结果展示与调试）
	if len(stdinInputs) > 0 {
		result.InputData = stdinInputs
	}

	if ex.DryRun {
		result.Duration = time.Since(startedAt)
		log.Printf("[DRY RUN] node %s: code (%s, %d bytes, %d stdin inputs)",
			node.ID, language, len(code), len(stdinInputs))
		return result, nil
	}

	// 写入临时文件
	tmpFile, err := os.CreateTemp("", "flowpipe-code-*."+getFileExtension(language))
	if err != nil {
		return result, fmt.Errorf("create temp file: %w", err)
	}
	defer os.Remove(tmpFile.Name())

	if _, err := tmpFile.WriteString(code); err != nil {
		tmpFile.Close()
		return result, fmt.Errorf("write code to temp file: %w", err)
	}
	tmpFile.Close()

	// 构建执行命令
	var cmd *exec.Cmd
	switch language {
	case "python", "python3":
		cmd = exec.CommandContext(ctx, findPython(), tmpFile.Name())
	case "node", "javascript", "js":
		cmd = exec.CommandContext(ctx, "node", tmpFile.Name())
	case "go":
		cmd = exec.CommandContext(ctx, "go", "run", tmpFile.Name())
	case "sh", "bash", "shell":
		cmd = exec.CommandContext(ctx, findShell(), tmpFile.Name())
	default:
		return result, fmt.Errorf("unsupported code language: %s", language)
	}

	// 如果有 fromEdge 输入，通过 stdin 传给子进程
	if len(stdinInputs) > 0 {
		stdin, err := cmd.StdinPipe()
		if err != nil {
			return result, fmt.Errorf("create stdin pipe: %w", err)
		}
		go func() {
			defer stdin.Close()
			for _, input := range stdinInputs {
				_, _ = stdin.Write([]byte(input))
				_, _ = stdin.Write([]byte("\n"))
			}
		}()
	}

	output, err := cmd.CombinedOutput()
	result.RawOutput = string(output)
	result.Duration = time.Since(startedAt)

	if err != nil {
		result.QoS = &event.NodeQoS{Success: false}
		return result, fmt.Errorf("code execution failed: %w: %s", err, string(output))
	}

	// 解析输出
	result.Items = parseOutputItems(string(output))
	result.Outputs = map[string]interface{}{
		"stdout": string(output),
	}
	result.QoS = &event.NodeQoS{Success: true}

	return result, nil
}

// downloadFileParams 下载 file 类型参数引用的远程文件
func (ex *LocalNodeExecutor) downloadFileParams(ctx context.Context, node *param.DAGNode, inputDir string) error {
	for _, p := range node.Params {
		if p.Type != param.ParamTypeFile {
			continue
		}
		if p.FromEdge {
			continue // 边注入的文件已经在上游处理
		}

		value := p.Value
		if value == nil {
			value = p.Default
		}
		if value == nil {
			continue
		}

		// 这里简化处理：实际实现需要解析 BinaryData 引用并下载
		// 当前版本假设 file 参数已经是本地路径
		_ = value
	}
	return nil
}

// parseOutputItems 将命令输出解析为 items
func parseOutputItems(output string) []param.Item {
	output = strings.TrimSpace(output)
	if output == "" {
		return []param.Item{{JSON: map[string]interface{}{"result": ""}}}
	}

	// 尝试解析为 JSON
	var items []param.Item

	// 尝试解析为 JSON 数组
	var jsonArr []map[string]interface{}
	if err := jsonUnmarshalArray(output, &jsonArr); err == nil && len(jsonArr) > 0 {
		for _, m := range jsonArr {
			items = append(items, param.Item{JSON: m})
		}
		return items
	}

	// 尝试解析为 JSON 对象
	var jsonObj map[string]interface{}
	if err := jsonUnmarshalObject(output, &jsonObj); err == nil {
		return []param.Item{{JSON: jsonObj}}
	}

	// 解析失败，按行切分为多个 item
	lines := strings.Split(output, "\n")
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		items = append(items, param.Item{JSON: map[string]interface{}{"line": line}})
	}

	if len(items) == 0 {
		items = append(items, param.Item{JSON: map[string]interface{}{"result": output}})
	}

	return items
}

// getFileExtension 根据语言获取文件扩展名
func getFileExtension(language string) string {
	switch language {
	case "python", "python3":
		return "py"
	case "node", "javascript", "js":
		return "js"
	case "go":
		return "go"
	case "sh", "bash", "shell":
		return "sh"
	default:
		return "txt"
	}
}

// --- JSON 解析辅助（避免在顶部引用 encoding/json） ---

func jsonUnmarshalArray(s string, v *[]map[string]interface{}) error {
	return jsonUnmarshal(s, v)
}

func jsonUnmarshalObject(s string, v *map[string]interface{}) error {
	return jsonUnmarshal(s, v)
}

// 内部使用 encoding/json，由单独的 json.go 提供
var _ = event.StatusRunning
