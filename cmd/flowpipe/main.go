// Package main 是 flowpipe CLI 的入口。
//
// 用法：
//
//	flowpipe run --workflow workflow.json [--base-dir ./] [--dry-run]
//	flowpipe validate --workflow workflow.json
//	flowpipe version
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/shavyn195/go-flowpipe/internal/engine"
	"github.com/shavyn195/go-flowpipe/internal/param"
)

const version = "0.1.0"

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	cmd := os.Args[1]
	args := os.Args[2:]

	switch cmd {
	case "run":
		runWorkflow(args)
	case "validate":
		validateWorkflow(args)
	case "version", "--version", "-v":
		fmt.Printf("flowpipe %s\n", version)
	case "help", "--help", "-h":
		printUsage()
	default:
		fmt.Fprintf(os.Stderr, "未知命令: %s\n\n", cmd)
		printUsage()
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Println(`flowpipe - DAG 工作流引擎

用法:
  flowpipe <command> [flags]

命令:
  run        执行工作流 JSON 文件
  validate   仅校验工作流定义（不执行）
  version    显示版本信息
  help       显示此帮助信息

run 命令参数:
  --workflow PATH    工作流 JSON 文件路径（必填）
  --base-dir PATH    services/ 所在的父目录（默认: 当前目录）
  --concurrency N    最大并发节点数（默认: 无限制）
  --timeout DUR      全局执行超时（默认: 2h）
  --dry-run          只打印命令不实际执行
  --verbose          开启详细日志

示例:
  flowpipe run --workflow wf.json --base-dir ./services --verbose
  flowpipe run --workflow wf.json --dry-run
  flowpipe validate --workflow wf.json`)
}

func runWorkflow(args []string) {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	workflowPath := fs.String("workflow", "", "工作流 JSON 文件路径（必填）")
	baseDir := fs.String("base-dir", ".", "services/ 所在的父目录")
	concurrency := fs.Int("concurrency", 0, "最大并发节点数（0=无限制）")
	timeout := fs.Duration("timeout", 2*time.Hour, "全局执行超时")
	dryRun := fs.Bool("dry-run", false, "只打印命令不实际执行")
	verbose := fs.Bool("verbose", false, "开启详细日志")

	if err := fs.Parse(args); err != nil {
		os.Exit(1)
	}

	if *workflowPath == "" {
		fmt.Fprintln(os.Stderr, "错误: --workflow 必填")
		os.Exit(1)
	}

	// 加载工作流
	wf, err := loadWorkflow(*workflowPath)
	if err != nil {
		log.Fatalf("加载工作流失败: %v", err)
	}

	// 构建引擎配置
	opts := []engine.EngineOption{
		engine.WithBaseDir(*baseDir),
		engine.WithGlobalTimeout(*timeout),
		engine.WithDryRun(*dryRun),
		engine.WithVerbose(*verbose),
		engine.WithWorkflowID(wf.Name),
		engine.WithExecutionID(generateExecutionID()),
	}
	if *concurrency > 0 {
		opts = append(opts, engine.WithConcurrency(*concurrency))
	}

	// 创建引擎
	e := engine.NewDAGEngine(opts...)

	// 处理 Ctrl+C 信号
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go func() {
		sig := <-sigCh
		log.Printf("收到信号 %v，取消执行...", sig)
		cancel()
	}()

	log.Printf("启动工作流 %q (execution=%s, nodes=%d)",
		wf.Name, generateExecutionID(), len(wf.Nodes))

	// 执行
	result, err := e.Execute(ctx, wf)
	if err != nil {
		log.Printf("工作流失败: %v", err)
		printResult(result)
		os.Exit(1)
	}

	printResult(result)
}

func validateWorkflow(args []string) {
	fs := flag.NewFlagSet("validate", flag.ExitOnError)
	workflowPath := fs.String("workflow", "", "工作流 JSON 文件路径（必填）")

	if err := fs.Parse(args); err != nil {
		os.Exit(1)
	}

	if *workflowPath == "" {
		fmt.Fprintln(os.Stderr, "错误: --workflow 必填")
		os.Exit(1)
	}

	wf, err := loadWorkflow(*workflowPath)
	if err != nil {
		log.Fatalf("加载工作流失败: %v", err)
	}

	// 校验 DAG 结构
	_, err = engine.NewDAGGraph(wf)
	if err != nil {
		fmt.Fprintf(os.Stderr, "DAG 无效: %v\n", err)
		os.Exit(1)
	}

	// 校验所有参数
	if err := param.ValidateAllNodeParams(wf.Nodes); err != nil {
		fmt.Fprintf(os.Stderr, "参数校验失败: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("OK: 工作流 %q 有效 (%d 节点, %d 边)\n",
		wf.Name, len(wf.Nodes), len(wf.Edges))
}

func loadWorkflow(path string) (*param.DAGWorkflow, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("读取文件: %w", err)
	}

	var wf param.DAGWorkflow
	if err := json.Unmarshal(data, &wf); err != nil {
		return nil, fmt.Errorf("解析 JSON: %w", err)
	}

	if wf.Version == "" {
		return nil, fmt.Errorf("缺少 version 字段（应为 \"2.0\"）")
	}
	if wf.Name == "" {
		return nil, fmt.Errorf("缺少 name 字段")
	}
	if len(wf.Nodes) == 0 {
		return nil, fmt.Errorf("工作流中没有节点")
	}

	return &wf, nil
}

func printResult(r *engine.ExecutionResult) {
	if r == nil {
		fmt.Println("无结果")
		return
	}

	fmt.Println("\n=== 执行结果 ===")
	fmt.Printf("Workflow:    %s\n", r.WorkflowID)
	fmt.Printf("Execution:   %s\n", r.ExecutionID)
	fmt.Printf("Status:      %s\n", r.Status)
	fmt.Printf("Started:     %s\n", r.StartedAt.Format(time.RFC3339))
	fmt.Printf("Completed:   %s\n", r.CompletedAt.Format(time.RFC3339))
	fmt.Printf("Duration:    %v\n", r.Duration)
	fmt.Printf("Nodes:       %d 个总计, %d 个失败\n", len(r.NodeResults), len(r.FailedNodes))

	if len(r.FailedNodes) > 0 {
		fmt.Println("\n失败节点:")
		for nodeID, errMsg := range r.FailedNodes {
			fmt.Printf("  - %s: %s\n", nodeID, truncate(errMsg, 80))
		}
	}

	fmt.Println("\n节点结果:")
	for nodeID, result := range r.NodeResults {
		if result == nil {
			fmt.Printf("  - %s: 结果为空\n", nodeID)
			continue
		}
		// 基本状态
		success := false
		var responseTime float64
		if result.QoS != nil {
			success = result.QoS.Success
			responseTime = result.QoS.ResponseTime
		}
		fmt.Printf("  - %s:\n", nodeID)
		fmt.Printf("      success:      %v\n", success)
		fmt.Printf("      duration:     %v\n", result.Duration)
		if result.QoS != nil {
			fmt.Printf("      qos:          success=%v responseTime=%.2fms throughput=%.0fB/s dataSizeIn=%d dataSizeOut=%d\n",
				result.QoS.Success, responseTime, result.QoS.Throughput,
				result.QoS.DataSizeIn, result.QoS.DataSizeOut)
		}
		if result.ServiceID != "" {
			fmt.Printf("      serviceId:    %s\n", result.ServiceID)
		}
		if result.TaskName != "" {
			fmt.Printf("      taskName:     %s\n", result.TaskName)
		}

		// Code 节点信息
		if result.CodeLanguage != "" {
			fmt.Printf("      codeLanguage: %s\n", result.CodeLanguage)
		}
		if result.CodeContent != "" {
			fmt.Printf("      code:         %s\n", truncate(strings.ReplaceAll(result.CodeContent, "\n", " \\n "), 200))
		}

		// 输入数据快照（fromEdge 注入的值）
		if result.InputData != nil {
			inputStr := fmt.Sprintf("%v", result.InputData)
			fmt.Printf("      inputData:    %s\n", truncate(inputStr, 200))
		}

		// Items（n8n 风格双通道数据流）
		if len(result.Items) > 0 {
			fmt.Printf("      items:        %d 个 item\n", len(result.Items))
			for i, item := range result.Items {
				if i >= 3 {
					fmt.Printf("                    ... (还有 %d 个)\n", len(result.Items)-3)
					break
				}
				parts := []string{}
				if item.JSON != nil {
					if b, err := json.Marshal(item.JSON); err == nil {
						parts = append(parts, "json="+truncate(string(b), 120))
					}
				}
				if len(item.Binary) > 0 {
					keys := []string{}
					for k := range item.Binary {
						keys = append(keys, k)
					}
					parts = append(parts, "binary=["+strings.Join(keys, ",")+"]")
				}
				fmt.Printf("                    [%d] %s\n", i, strings.Join(parts, " "))
			}
		}

		// Outputs（V1.0 兼容字段）
		if len(result.Outputs) > 0 {
			for name, val := range result.Outputs {
				valStr := strings.TrimSpace(fmt.Sprintf("%v", val))
				fmt.Printf("      output.%s: %s\n", name, truncate(valStr, 200))
			}
		}

		// 输出文件元数据
		if len(result.OutputMetadata) > 0 {
			fmt.Printf("      outputFiles:\n")
			for _, om := range result.OutputMetadata {
				fmt.Printf("        - %s (name=%s, mime=%s, size=%d)\n",
					om.Path, om.Name, om.MimeType, om.Size)
			}
		}

		// 原始输出（Outputs 未覆盖时显示 RawOutput）
		if _, hasStdout := result.Outputs["stdout"]; !hasStdout && result.RawOutput != "" {
			rawStr := strings.TrimSpace(result.RawOutput)
			if rawStr != "" {
				fmt.Printf("      rawOutput:    %s\n", truncate(rawStr, 200))
			}
		}
	}
}

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max-3] + "..."
}

func generateExecutionID() string {
	return fmt.Sprintf("exec-%d", time.Now().UnixNano())
}
