// Package workflow 提供 go-flowpipe 的公共 API。
// 应用程序可以 import 此包作为库使用，而不必通过 CLI 调用。
//
// 示例:
//
//	import "github.com/shavyn195/go-flowpipe/pkg/workflow"
//
//	eng := workflow.New(
//	    workflow.WithBaseDir("./services"),
//	    workflow.WithConcurrency(4),
//	)
//	result, err := eng.ExecuteFile(ctx, "workflow.json")
//	if err != nil { ... }
package workflow

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/shavyn195/go-flowpipe/internal/engine"
	"github.com/shavyn195/go-flowpipe/internal/param"
)

// Engine 工作流引擎（公共 API）
type Engine struct {
	eng *engine.DAGEngine
}

// Option 引擎配置选项
type Option = engine.EngineOption

// 公共选项（转发到 engine 包）
var (
	WithBaseDir       = engine.WithBaseDir
	WithConcurrency   = engine.WithConcurrency
	WithGlobalTimeout = engine.WithGlobalTimeout
	WithDryRun        = engine.WithDryRun
	WithVerbose       = engine.WithVerbose
	WithFailfast      = engine.WithFailfast
	WithWorkflowID    = engine.WithWorkflowID
	WithExecutionID   = engine.WithExecutionID
	WithReporter      = engine.WithReporter
	WithNodeExecutor  = engine.WithNodeExecutor
	WithEnvPrefix     = engine.WithEnvPrefix
	WithDefaultBucket = engine.WithDefaultBucket
)

// New 创建工作流引擎
func New(opts ...Option) *Engine {
	return &Engine{eng: engine.NewDAGEngine(opts...)}
}

// ExecuteFile 从 JSON 文件加载工作流并执行
func (e *Engine) ExecuteFile(ctx context.Context, path string) (*Result, error) {
	wf, err := LoadFromFile(path)
	if err != nil {
		return nil, fmt.Errorf("load workflow: %w", err)
	}
	return e.Execute(ctx, wf)
}

// Execute 执行已加载的工作流
func (e *Engine) Execute(ctx context.Context, wf *param.DAGWorkflow) (*Result, error) {
	r, err := e.eng.Execute(ctx, wf)
	if err != nil {
		return &Result{internal: r}, err
	}
	return &Result{internal: r}, nil
}

// Validate 仅校验工作流定义（不执行）
func (e *Engine) Validate(wf *param.DAGWorkflow) error {
	if _, err := engine.NewDAGGraph(wf); err != nil {
		return fmt.Errorf("invalid DAG: %w", err)
	}
	if err := param.ValidateAllNodeParams(wf.Nodes); err != nil {
		return fmt.Errorf("param validation: %w", err)
	}
	return nil
}

// Result 工作流执行结果（公共 API）
type Result struct {
	internal *engine.ExecutionResult
}

// Status 获取执行状态
func (r *Result) Status() string {
	if r.internal == nil {
		return "unknown"
	}
	return r.internal.Status
}

// Duration 获取执行耗时
func (r *Result) Duration() time.Duration {
	if r.internal == nil {
		return 0
	}
	return r.internal.Duration
}

// FailedNodes 获取失败节点 map (nodeID → errorMsg)
func (r *Result) FailedNodes() map[string]string {
	if r.internal == nil {
		return nil
	}
	return r.internal.FailedNodes
}

// NodeResult 获取指定节点的执行结果
func (r *Result) NodeResult(nodeID string) (*NodeResult, bool) {
	if r.internal == nil || r.internal.NodeResults == nil {
		return nil, false
	}
	nr, ok := r.internal.NodeResults[nodeID]
	if !ok {
		return nil, false
	}
	return &NodeResult{internal: nr}, true
}

// AllNodeResults 获取所有节点的执行结果
func (r *Result) AllNodeResults() map[string]*NodeResult {
	if r.internal == nil {
		return nil
	}
	results := make(map[string]*NodeResult, len(r.internal.NodeResults))
	for k, v := range r.internal.NodeResults {
		results[k] = &NodeResult{internal: v}
	}
	return results
}

// NodeResult 单个节点的执行结果
type NodeResult struct {
	internal *engine.NodeResult
}

// RawOutput 获取命令的原始输出
func (r *NodeResult) RawOutput() string {
	if r.internal == nil {
		return ""
	}
	return r.internal.RawOutput
}

// Duration 获取节点执行耗时
func (r *NodeResult) Duration() time.Duration {
	if r.internal == nil {
		return 0
	}
	return r.internal.Duration
}

// Items 获取节点输出的 items (n8n 风格数据流)
func (r *NodeResult) Items() []param.Item {
	if r.internal == nil {
		return nil
	}
	return r.internal.Items
}

// ServiceID 获取服务 ID
func (r *NodeResult) ServiceID() string {
	if r.internal == nil {
		return ""
	}
	return r.internal.ServiceID
}

// LoadFromFile 从 JSON 文件加载工作流定义
func LoadFromFile(path string) (*param.DAGWorkflow, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read file: %w", err)
	}
	return LoadFromBytes(data)
}

// LoadFromBytes 从 JSON 字节加载工作流定义
func LoadFromBytes(data []byte) (*param.DAGWorkflow, error) {
	var wf param.DAGWorkflow
	if err := json.Unmarshal(data, &wf); err != nil {
		return nil, fmt.Errorf("parse JSON: %w", err)
	}
	if wf.Version == "" {
		return nil, fmt.Errorf("missing version field")
	}
	if wf.Name == "" {
		return nil, fmt.Errorf("missing name field")
	}
	if len(wf.Nodes) == 0 {
		return nil, fmt.Errorf("no nodes in workflow")
	}
	return &wf, nil
}

// StatusReporter 状态上报接口（公共 API）
type StatusReporter = engine.StatusReporter

// StatusReport 状态报告（公共 API）
type StatusReport = engine.StatusReport

// ExecutionEvent 执行事件（公共 API）
type ExecutionEvent = engine.ExecutionEvent
