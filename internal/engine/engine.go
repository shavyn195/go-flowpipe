// Package engine 实现 DAG 工作流引擎。
// 融合 go-task 的工程美学（Functional Options、信号量并发、执行去重）
// 与 n8n 的调度智慧（DAG 拓扑排序、变量传递链、条件显示）。
package engine

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/shavyn195/go-flowpipe/internal/param"
)

// DAGEngine DAG 工作流引擎
type DAGEngine struct {
	// 配置（通过 Functional Options 注入）
	concurrencySemaphore chan struct{}  // 并发信号量（nil=无限）
	globalTimeout        time.Duration  // 全局超时
	verbose              bool           // 详细日志
	failfast             bool           // 快速失败
	dryRun               bool           // 干跑模式
	baseDir              string         // 服务基础目录
	workflowID           string         // 工作流 ID
	executionID          string         // 执行 ID
	reporter             StatusReporter // 状态上报器
	nodeExecutor         NodeExecutor   // 节点执行器（策略模式：Local / K8s / 自定义）
	envPrefix            string         // 注入给服务进程的环境变量前缀（默认 WORKFLOW_）
	defaultBucket        string         // 默认存储桶名（用于 StorageID 下载）

	// 运行时状态
	graph             *DAGGraph                  // DAG 图
	nodeResults       map[string]*NodeResult     // 节点执行结果
	nodeResultsMu     sync.RWMutex               // 保护 nodeResults
	executionHashes   map[string]context.Context // 执行去重 hash → context
	executionHashesMu sync.Mutex                 // 保护 executionHashes
}

// NewDAGEngine 创建 DAG 引擎（Functional Options 模式）
func NewDAGEngine(opts ...EngineOption) *DAGEngine {
	e := &DAGEngine{
		globalTimeout:   2 * time.Hour,   // 默认全局超时 2 小时
		failfast:        true,             // 默认快速失败
		envPrefix:       "WORKFLOW_",      // 默认环境变量前缀
		defaultBucket:   "workflow-data",  // 默认存储桶
		nodeResults:     make(map[string]*NodeResult),
		executionHashes: make(map[string]context.Context),
	}

	for _, opt := range opts {
		opt.ApplyToEngine(e)
	}

	return e
}

// Execute 执行 DAG 工作流
func (e *DAGEngine) Execute(ctx context.Context, wf *param.DAGWorkflow) (*ExecutionResult, error) {
	startedAt := time.Now()

	// 1. 解析构建 DAG 图
	graph, err := NewDAGGraph(wf)
	if err != nil {
		return nil, fmt.Errorf("failed to build DAG: %w", err)
	}
	e.graph = graph

	// 2. 校验所有参数
	if err := param.ValidateAllNodeParams(wf.Nodes); err != nil {
		return nil, fmt.Errorf("param validation failed: %w", err)
	}

	// 3. 全局超时 context
	ctx, cancel := context.WithTimeout(ctx, e.globalTimeout)
	defer cancel()

	// 4. 上报工作流开始
	e.reportStatus(WorkflowStarted, "", nil)

	e.logVerbose("DAG engine started: workflow=%s, execution=%s, nodes=%d, edges=%d",
		e.workflowID, e.executionID, len(wf.Nodes), len(wf.Edges))

	if e.verbose {
		order := graph.TopologicalOrder()
		e.logVerbose("topological order: %v", order)
	}

	// 5. Kahn 拓扑调度循环
	result, err := e.scheduleAndExecute(ctx, graph)

	// 6. 组装最终结果
	execResult := &ExecutionResult{
		WorkflowID:  e.workflowID,
		ExecutionID: e.executionID,
		StartedAt:   startedAt,
		CompletedAt: time.Now(),
		Duration:    time.Since(startedAt),
		NodeResults: e.nodeResults,
		FailedNodes: make(map[string]string),
	}

	if result != nil {
		execResult.FailedNodes = result.FailedNodes
	}

	if err != nil {
		execResult.Status = "failed"
		e.reportStatus(WorkflowFailed, "", err)
		return execResult, err
	}

	if len(execResult.FailedNodes) > 0 {
		execResult.Status = "partial"
		e.reportStatus(WorkflowFailed, "", fmt.Errorf("%d nodes failed", len(execResult.FailedNodes)))
	} else {
		execResult.Status = "completed"
		e.reportStatus(WorkflowCompleted, "", nil)
	}

	return execResult, nil
}

// reportStatus 引擎内部上报方法
func (e *DAGEngine) reportStatus(event ExecutionEvent, nodeID string, err error) {
	log.Printf("[dag-engine] reportStatus called: event=%s, nodeID=%s, reporter_nil=%v", event, nodeID, e.reporter == nil)
	if e.reporter == nil {
		return
	}

	report := &StatusReport{
		WorkflowID:  e.workflowID,
		ExecutionID: e.executionID,
		Event:       event,
		NodeID:      nodeID,
		Timestamp:   time.Now(),
	}

	if err != nil {
		report.Error = err.Error()
	}

	if reportErr := e.reporter.Report(report); reportErr != nil {
		log.Printf("[dag-engine] status report failed: %v", reportErr)
	}
}

// reportNodeCompleted 上报节点完成状态（包含inputData和qos）
func (e *DAGEngine) reportNodeCompleted(node *param.DAGNode, result *NodeResult) {
	if e.reporter == nil || result == nil {
		log.Printf("[dag-engine] Node %s completed but reporter is nil, skipping report", node.ID)
		return
	}

	log.Printf("[dag-engine] Reporting node completed: node=%s, hasQoS=%v, duration=%v",
		node.ID, result.QoS != nil, result.Duration)

	// 构建输出数据（包含文件路径和 stdout JSON）
	outputData := make(map[string]interface{})
	for k, v := range result.Outputs {
		outputData[k] = v
	}
	if len(result.Items) > 0 {
		if len(result.Items[0].JSON) > 0 {
			for k, v := range result.Items[0].JSON {
				outputData[k] = v
			}
		}
	}

	report := &StatusReport{
		WorkflowID:   e.workflowID,
		ExecutionID:  e.executionID,
		Event:        NodeCompleted,
		NodeID:       node.ID,
		Timestamp:    time.Now(),
		InputData:    result.InputData,
		OutputData:   outputData,
		ServiceID:    result.ServiceID,
		TaskName:     result.TaskName,
		CodeContent:  result.CodeContent,
		CodeLanguage: result.CodeLanguage,
		Duration:     result.Duration,
	}

	if result.QoS != nil {
		report.QoS = &NodeQoS{
			ResponseTime: result.QoS.ResponseTime,
			Throughput:   result.QoS.Throughput,
			Success:      result.QoS.Success,
			DataSizeIn:   result.QoS.DataSizeIn,
			DataSizeOut:  result.QoS.DataSizeOut,
		}
	}

	if reportErr := e.reporter.Report(report); reportErr != nil {
		log.Printf("[dag-engine] node completed report failed: %v", reportErr)
	}
}

// reportNodeFailed 上报节点失败状态（包含错误信息和已有的结果）
func (e *DAGEngine) reportNodeFailed(node *param.DAGNode, result *NodeResult, err error) {
	log.Printf("[dag-engine] reportNodeFailed called: node=%s, reporter_nil=%v, result_nil=%v",
		node.ID, e.reporter == nil, result == nil)
	if e.reporter == nil {
		log.Printf("[dag-engine] Node %s failed but reporter is nil, skipping report", node.ID)
		return
	}

	log.Printf("[dag-engine] Reporting node failed: node=%s, error=%v", node.ID, err)

	report := &StatusReport{
		WorkflowID:  e.workflowID,
		ExecutionID: e.executionID,
		Event:       NodeFailed,
		NodeID:      node.ID,
		Timestamp:   time.Now(),
	}

	if err != nil {
		report.Error = err.Error()
	}

	if result != nil {
		report.InputData = result.InputData
		outputData := make(map[string]interface{})
		for k, v := range result.Outputs {
			outputData[k] = v
		}
		if len(result.Items) > 0 && len(result.Items[0].JSON) > 0 {
			for k, v := range result.Items[0].JSON {
				outputData[k] = v
			}
		}
		report.OutputData = outputData
		report.ServiceID = result.ServiceID
		if result.QoS != nil {
			report.QoS = &NodeQoS{
				ResponseTime: result.QoS.ResponseTime,
				Throughput:   result.QoS.Throughput,
				Success:      result.QoS.Success,
				DataSizeIn:   result.QoS.DataSizeIn,
				DataSizeOut:  result.QoS.DataSizeOut,
			}
		}
	}

	if reportErr := e.reporter.Report(report); reportErr != nil {
		log.Printf("[dag-engine] node failed report failed: %v", reportErr)
	}
}

// logVerbose 详细日志（仅在 verbose 模式下输出）
func (e *DAGEngine) logVerbose(format string, args ...interface{}) {
	if e.verbose {
		msg := fmt.Sprintf(format, args...)
		log.Printf("[dag-engine] %s", msg)
	}
}
