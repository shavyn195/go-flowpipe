// Package event 定义工作流执行事件类型。
// 这些事件由引擎在执行过程中产生，通过 StatusReporter 接口上报。
// 可用于 SSE 推送、日志收集、进度监控等场景。
package event

import "time"

// Status 工作流执行状态（通用，与具体业务无关）
type Status string

const (
	StatusPending Status = "PENDING" // 待执行
	StatusRunning Status = "RUNNING" // 执行中
	StatusSuccess Status = "SUCCESS" // 执行成功
	StatusFailed  Status = "FAILED"  // 执行失败
	StatusSkipped Status = "SKIPPED" // 跳过（如依赖失败时）
)

// Event 工作流事件
type Event struct {
	WorkflowID   string                 `json:"workflow_id,omitempty"`   // 工作流ID
	ExecutionID  string                 `json:"execution_id,omitempty"`  // 执行ID
	Status       Status                 `json:"status"`                  // 当前状态
	Message      string                 `json:"message,omitempty"`       // 状态描述信息
	Timestamp    time.Time              `json:"timestamp"`               // 事件时间
	Metadata     map[string]interface{} `json:"metadata,omitempty"`      // 额外元数据
	NodeStatuses map[string]NodeStatus  `json:"node_statuses,omitempty"` // 节点状态（用于前端实时更新）
}

// NodeStatus 节点状态
type NodeStatus struct {
	Status       string      `json:"status"`                 // 节点状态: RUNNING, SUCCESS, FAILED
	Message      string      `json:"message,omitempty"`      // 状态消息
	InputData    interface{} `json:"inputData,omitempty"`    // 输入数据（用于前端工作流画布显示）
	OutputData   interface{} `json:"outputData,omitempty"`   // 输出数据
	ErrorMessage string      `json:"errorMessage,omitempty"` // 错误信息
	QoS          *NodeQoS    `json:"qos,omitempty"`          // QoS统计数据
	ServiceID    string      `json:"serviceId,omitempty"`    // 服务ID
	StartedAt    *int64      `json:"startedAt,omitempty"`    // 开始时间戳（毫秒）
	CompletedAt  *int64      `json:"completedAt,omitempty"`  // 完成时间戳（毫秒）
	DurationMs   int64       `json:"durationMs,omitempty"`   // 执行耗时（毫秒）
	TaskName     string      `json:"taskName,omitempty"`     // 任务名称
	CodeContent  string      `json:"codeContent,omitempty"`  // Code节点的代码内容
	CodeLanguage string      `json:"codeLanguage,omitempty"` // Code节点的代码语言
}

// NodeQoS 节点执行QoS统计
type NodeQoS struct {
	ResponseTime float64 `json:"responseTime"` // 响应时间（毫秒）
	Throughput   float64 `json:"throughput"`   // 吞吐量（字节/秒）
	Success      bool    `json:"success"`      // 执行是否成功
	DataSizeIn   int64   `json:"dataSizeIn"`   // 输入数据大小（字节）
	DataSizeOut  int64   `json:"dataSizeOut"`  // 输出数据大小（字节）
}

// NewEvent 创建新事件
func NewEvent(workflowID string, status Status, message string) Event {
	return Event{
		WorkflowID: workflowID,
		Status:     status,
		Message:    message,
		Timestamp:  time.Now(),
	}
}
