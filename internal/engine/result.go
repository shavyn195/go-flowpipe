package engine

import (
	"fmt"
	"log"
	"time"

	"github.com/shavyn195/go-flowpipe/internal/event"
	"github.com/shavyn195/go-flowpipe/internal/param"
)

// NodeResult 节点执行结果
type NodeResult struct {
	NodeID         string                 `json:"nodeId"`
	Items          []param.Item           `json:"items,omitempty"`        // V2.0: n8n 风格 items 数据
	Outputs        map[string]interface{} `json:"outputs,omitempty"`      // V1.0 兼容: outputName -> path/value
	OutputMetadata []*OutputMetadata      `json:"outputMetadata"`         // 输出文件元数据
	RawOutput      string                 `json:"rawOutput"`              // 原始命令输出
	Duration       time.Duration          `json:"duration"`               // 执行耗时
	InputData      interface{}            `json:"inputData,omitempty"`    // 输入数据快照
	QoS            *event.NodeQoS         `json:"qos,omitempty"`          // QoS 统计
	ServiceID      string                 `json:"serviceId,omitempty"`    // 服务 ID
	TaskName       string                 `json:"taskName,omitempty"`     // 任务名
	CodeContent    string                 `json:"codeContent,omitempty"`  // Code 节点源码内容
	CodeLanguage   string                 `json:"codeLanguage,omitempty"` // Code 节点语言
}

// GetOutput 按名称返回输出值。
// V2.0 先查 Items（json/binary），再回退到旧的 Outputs map。
// V2.1: 若节点没有该输出，返回 (nil, nil) 而非 error，
// 因为下游节点可能并不依赖该输出。
func (r *NodeResult) GetOutput(name string) (interface{}, error) {
	if r == nil {
		return nil, fmt.Errorf("node result is nil")
	}
	// V2.0: 在 Items 中查找
	if len(r.Items) > 0 {
		for _, item := range r.Items {
			// 先查 binary
			if item.Binary != nil {
				if bd, ok := item.Binary[name]; ok {
					return bd, nil
				}
			}
			// 再查 json
			if item.JSON != nil {
				if val, ok := item.JSON[name]; ok {
					return val, nil
				}
			}
		}
	}
	// V1.0 兼容: 在旧的 Outputs map 中查找
	if r.Outputs != nil {
		if val, ok := r.Outputs[name]; ok {
			return val, nil
		}
	}
	// V2.1: 未找到，返回 (nil, nil) 表示可选输出缺失
	log.Printf("[GetOutput] 节点 %s 中未找到输出 %q，返回 nil（可选输出）", r.NodeID, name)
	return nil, nil
}

// GetItems 返回所有 Items（V2.0）
func (r *NodeResult) GetItems() []param.Item {
	if r == nil {
		return nil
	}
	return r.Items
}

// GetBinaryData 按名称从 Items 中返回 BinaryData（返回第一个包含该 key 的 Item）
func (r *NodeResult) GetBinaryData(name string) (*param.BinaryData, error) {
	if r == nil || len(r.Items) == 0 {
		return nil, fmt.Errorf("no items in node %s", r.NodeID)
	}
	for _, item := range r.Items {
		if item.Binary != nil {
			if bd, ok := item.Binary[name]; ok {
				return bd, nil
			}
		}
	}
	return nil, fmt.Errorf("binary %q not found in node %s items", name, r.NodeID)
}

// ExecutionResult 工作流执行汇总
type ExecutionResult struct {
	WorkflowID  string                 `json:"workflowId"`
	ExecutionID string                 `json:"executionId"`
	Status      string                 `json:"status"` // "completed" | "failed" | "partial"
	StartedAt   time.Time              `json:"startedAt"`
	CompletedAt time.Time              `json:"completedAt"`
	Duration    time.Duration          `json:"duration"`
	NodeResults map[string]*NodeResult `json:"nodeResults"` // nodeID -> result
	FailedNodes map[string]string      `json:"failedNodes"` // nodeID -> error message
}

// OutputMetadata 输出文件元数据
type OutputMetadata struct {
	Path      string                 `json:"path"`
	Name      string                 `json:"name"`
	Size      int64                  `json:"size"`
	MimeType  string                 `json:"mime_type"`
	FileType  string                 `json:"file_type"`
	Extension string                 `json:"extension,omitempty"`
	RowCount  int                    `json:"row_count,omitempty"`
	FileCount int                    `json:"file_count,omitempty"`
	ModTime   string                 `json:"mod_time,omitempty"`
	IsDir     bool                   `json:"is_dir,omitempty"`
	Preview   interface{}            `json:"preview,omitempty"`
	Extra     map[string]interface{} `json:"extra,omitempty"`
}

// ExecutionEvent 执行事件类型
type ExecutionEvent string

const (
	// 工作流级别
	WorkflowStarted   ExecutionEvent = "WORKFLOW_STARTED"
	WorkflowCompleted ExecutionEvent = "WORKFLOW_COMPLETED"
	WorkflowFailed    ExecutionEvent = "WORKFLOW_FAILED"

	// 节点级别
	NodeStarted   ExecutionEvent = "NODE_STARTED"
	NodeExecuting ExecutionEvent = "NODE_EXECUTING"
	NodeRetrying  ExecutionEvent = "NODE_RETRYING"
	NodeCompleted ExecutionEvent = "NODE_COMPLETED"
	NodeFailed    ExecutionEvent = "NODE_FAILED"
	NodeSkipped   ExecutionEvent = "NODE_SKIPPED"
)

// StatusReport 状态报告（可推送到外部监控系统）
type StatusReport struct {
	WorkflowID   string         `json:"workflowId"`
	ExecutionID  string         `json:"executionId"`
	Event        ExecutionEvent `json:"event"`
	NodeID       string         `json:"nodeId,omitempty"`
	Timestamp    time.Time      `json:"timestamp"`
	Message      string         `json:"message,omitempty"`
	Error        string         `json:"error,omitempty"`
	Progress     *Progress      `json:"progress,omitempty"`
	InputData    interface{}    `json:"inputData,omitempty"`    // 输入数据
	OutputData   interface{}    `json:"outputData,omitempty"`   // 输出数据
	QoS          *NodeQoS       `json:"qos,omitempty"`          // QoS 统计
	ServiceID    string         `json:"serviceId,omitempty"`    // 服务 ID
	TaskName     string         `json:"taskName,omitempty"`     // 任务名
	CodeContent  string         `json:"codeContent,omitempty"`  // Code 节点源码内容
	CodeLanguage string         `json:"codeLanguage,omitempty"` // Code 节点语言
	Duration     time.Duration  `json:"duration,omitempty"`     // 执行耗时
}

// NodeQoS 节点执行 QoS 统计（用于状态上报）
type NodeQoS struct {
	ResponseTime float64 `json:"responseTime"` // 响应时间（ms）
	Throughput   float64 `json:"throughput"`   // 吞吐量（bytes/sec）
	Success      bool    `json:"success"`      // 执行是否成功
	DataSizeIn   int64   `json:"dataSizeIn"`   // 输入数据大小（bytes）
	DataSizeOut  int64   `json:"dataSizeOut"`  // 输出数据大小（bytes）
}

// Progress 执行进度
type Progress struct {
	Total     int `json:"total"`     // 总节点数
	Completed int `json:"completed"` // 已完成
	Failed    int `json:"failed"`    // 失败数
	Running   int `json:"running"`   // 运行中
}

// StatusReporter 状态上报接口。
// 实现可将执行事件推送到 SSE、消息队列、日志系统等。
type StatusReporter interface {
	Report(report *StatusReport) error
}
