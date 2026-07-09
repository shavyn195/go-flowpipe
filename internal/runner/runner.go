// Package runner 提供统一的服务命令执行器。
// 通过 ServiceMetadata.CommandTemplate 实现统一的命令构建与执行，
// 取代为每种运行时（Python/Java/Go）编写独立执行函数的做法。
package runner

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/shavyn195/go-flowpipe/internal/param"
)

// RunConfig 命令执行配置
type RunConfig struct {
	Metadata  *ServiceMetadata   // 服务元数据
	Args      *param.CommandArgs // 命令参数（来自 param.BuildCommandArgs）
	BaseDir   string             // 服务基础目录
	ServiceID string             // 服务 ID
	DryRun    bool               // 干跑模式
	NodeID    string             // 节点 ID（日志用）
	Verbose   bool               // 详细日志
}

// RunCommand 统一命令执行器
func RunCommand(ctx context.Context, cfg RunConfig) (string, error) {
	serviceDir := filepath.Join(cfg.BaseDir, "services", cfg.ServiceID)
	executablePath := filepath.Join(serviceDir, cfg.Metadata.Executable)

	var parts []string

	// 优先使用结构化 Command + Args（方案A）
	if cfg.Metadata.Command != "" {
		// 把 Command 字段也替换 {executable}
		cmd := strings.ReplaceAll(cfg.Metadata.Command, "{executable}", executablePath)
		if cfg.Args != nil {
			for key, val := range cfg.Args.Substitutions {
				cmd = strings.ReplaceAll(cmd, "{"+key+"}", val)
			}
		}
		parts = append(parts, cmd)
		for _, arg := range cfg.Metadata.Args {
			arg = strings.ReplaceAll(arg, "{executable}", executablePath)
			if cfg.Args != nil {
				for key, val := range cfg.Args.Substitutions {
					arg = strings.ReplaceAll(arg, "{"+key+"}", val)
				}
			}
			parts = append(parts, arg)
		}
	} else {
		// 向后兼容：commandTemplate 字符串路径
		cmdStr := cfg.Metadata.CommandTemplate
		cmdStr = strings.ReplaceAll(cmdStr, "{executable}", executablePath)

		// 替换参数占位符 {key} → value
		if cfg.Args != nil {
			for key, value := range cfg.Args.Substitutions {
				cmdStr = strings.ReplaceAll(cmdStr, "{"+key+"}", value)
			}
		}

		// 自动注入 {input} → 服务input目录, {output} → 服务output目录
		if strings.Contains(cmdStr, "{input}") {
			cmdStr = strings.ReplaceAll(cmdStr, "{input}", filepath.Join(serviceDir, "input"))
		}
		if strings.Contains(cmdStr, "{output}") {
			cmdStr = strings.ReplaceAll(cmdStr, "{output}", filepath.Join(serviceDir, "output"))
		}

		// 解析命令
		parts = parseCommand(cmdStr)
	}

	if len(parts) == 0 {
		return "", fmt.Errorf("empty command after template resolution")
	}

	// Python 命令兼容（python3 → python 自动降级，Windows Store stub 规避）
	if parts[0] == "python3" || parts[0] == "python" {
		pythonPath := findPythonPath()
		if pythonPath != "" {
			parts[0] = pythonPath
		}
	}

	// bash 命令兼容（bash → sh 自动降级，Windows 环境友好）
	if parts[0] == "bash" {
		if _, err := exec.LookPath("bash"); err != nil {
			if _, err := exec.LookPath("sh"); err == nil {
				parts[0] = "sh"
			}
		}
	}

	// 附加额外参数（--name value 形式）
	if cfg.Args != nil && len(cfg.Args.ExtraArgs) > 0 {
		parts = append(parts, cfg.Args.ExtraArgs...)
	}

	// 附加位置参数（按顺序追加，不加 --name 前缀）
	if cfg.Args != nil && len(cfg.Args.PositionalArgs) > 0 {
		parts = append(parts, cfg.Args.PositionalArgs...)
	}

	if cfg.Verbose {
		log.Printf("[runner] node %s: command = %s", cfg.NodeID, strings.Join(parts, " "))
	}

	// 干跑模式
	if cfg.DryRun {
		log.Printf("[DRY RUN] node %s: %s", cfg.NodeID, strings.Join(parts, " "))
		return "", nil
	}

	// 执行命令前，确保可执行文件有执行权限
	if err := os.Chmod(executablePath, 0o755); err != nil {
		log.Printf("[runner] node %s: failed to chmod executable: %v", cfg.NodeID, err)
	}

	// 执行命令
	cmd := exec.CommandContext(ctx, parts[0], parts[1:]...)
	cmd.Dir = serviceDir

	// 设置环境变量
	if cfg.Args != nil && len(cfg.Args.EnvVars) > 0 {
		cmd.Env = append(os.Environ(), cfg.Args.EnvVars...)
	}

	output, err := cmd.CombinedOutput()
	if err != nil {
		return string(output), fmt.Errorf("command execution failed (exit: %v): %s", err, string(output))
	}

	return string(output), nil
}

// parseCommand 解析命令字符串为参数数组。
// 支持简单的引号处理（处理路径中包含空格的情况）。
func parseCommand(cmdStr string) []string {
	var parts []string
	var current strings.Builder
	inSingleQuote := false
	inDoubleQuote := false

	for _, ch := range cmdStr {
		switch {
		case ch == '\'' && !inDoubleQuote:
			inSingleQuote = !inSingleQuote
		case ch == '"' && !inSingleQuote:
			inDoubleQuote = !inDoubleQuote
		case ch == ' ' && !inSingleQuote && !inDoubleQuote:
			if current.Len() > 0 {
				parts = append(parts, current.String())
				current.Reset()
			}
		default:
			current.WriteRune(ch)
		}
	}

	if current.Len() > 0 {
		parts = append(parts, current.String())
	}

	return parts
}
