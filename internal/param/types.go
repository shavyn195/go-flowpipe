// Package param 实现了 n8n 的结构化参数类型系统。
// 精简 8 种参数类型（从 n8n 的 23 种中提取），覆盖工作流的全部业务需求：
// 单文件/多文件、基本类型、复杂 JSON、组合嵌套，以及 displayRules 条件显示。
package param

import "fmt"

// ParamType 参数类型枚举（仿 n8n，精简 8 种）
type ParamType string

const (
	ParamTypeString       ParamType = "string"       // 字符串（含文本 / 密码 / 多行）
	ParamTypeNumber       ParamType = "number"       // 数字（含 min / max / step）
	ParamTypeBoolean      ParamType = "boolean"      // 布尔开关
	ParamTypeOptions      ParamType = "options"      // 下拉单选
	ParamTypeMultiOptions ParamType = "multiOptions" // 下拉多选
	ParamTypeFile         ParamType = "file"         // 文件上传（含单文件 / 多文件 / accept）
	ParamTypeJSON         ParamType = "json"         // JSON 编辑器
	ParamTypeCollection   ParamType = "collection"   // 分组折叠（递归嵌套子参数）
)

// NodeParam 节点参数定义（仿 n8n INodeProperties）
type NodeParam struct {
	Name        string      `json:"name"`                  // 参数标识（英文，用于命令行占位符）
	DisplayName string      `json:"displayName"`           // 前端展示名称
	Type        ParamType   `json:"type"`                  // 参数类型
	Required    bool        `json:"required"`              // 是否必填
	Default     interface{} `json:"default,omitempty"`     // 默认值
	Value       interface{} `json:"value,omitempty"`       // 用户填写的值
	Hint        string      `json:"hint,omitempty"`        // 输入提示
	Description string      `json:"description,omitempty"` // 参数描述
	Placeholder string      `json:"placeholder,omitempty"` // 占位文本

	// 类型约束
	TypeOptions *TypeConstraints `json:"typeOptions,omitempty"` // 各类型的特定约束

	// 选项列表（options / multiOptions 专用）
	Options []ParamOption `json:"options,omitempty"`

	// 条件显示规则（仿 n8n displayOptions）
	DisplayRules *DisplayRules `json:"displayRules,omitempty"`

	// 嵌套子参数（collection 专用）
	Children []NodeParam `json:"children,omitempty"`

	// DAG 边连接标记
	FromEdge  bool   `json:"fromEdge,omitempty"`  // 是否来自上游边连接（运行时注入）
	OutputRef string `json:"outputRef,omitempty"` // 引用的上游输出名（调试用）

	// 命令行参数传递方式
	Positional      bool `json:"positional,omitempty"`      // 是否作为位置参数传递（不添加 --name 前缀）
	PositionalOrder int  `json:"positionalOrder,omitempty"` // 位置参数的顺序（从 1 开始）
}

// TypeConstraints 各类型的特有约束选项
type TypeConstraints struct {
	// Number 类型约束
	MinValue *float64 `json:"minValue,omitempty"` // 最小值
	MaxValue *float64 `json:"maxValue,omitempty"` // 最大值
	Step     *float64 `json:"step,omitempty"`     // 步长

	// String 类型约束
	MaxLength *int   `json:"maxLength,omitempty"` // 最大长度
	MinLength *int   `json:"minLength,omitempty"` // 最小长度
	Multiline bool   `json:"multiline,omitempty"` // 是否多行
	Password  bool   `json:"password,omitempty"`  // 是否密码输入
	Pattern   string `json:"pattern,omitempty"`   // 正则校验模式

	// File 类型约束
	Accept      string `json:"accept,omitempty"`      // 允许的文件类型（MIME / 扩展名）
	MaxFileSize int64  `json:"maxFileSize,omitempty"` // 最大文件大小（字节）
	Multiple    bool   `json:"multiple,omitempty"`    // 是否允许多文件

	// JSON 类型约束
	JSONSchema string `json:"jsonSchema,omitempty"` // JSON Schema 验证规则
}

// ParamOption 选项（用于 options / multiOptions）
type ParamOption struct {
	Name        string      `json:"name"`                  // 选项显示名
	Value       interface{} `json:"value"`                 // 选项值
	Description string      `json:"description,omitempty"` // 选项说明
}

// DisplayRules 条件显示规则（仿 n8n displayOptions）
type DisplayRules struct {
	Show []DisplayCondition `json:"show,omitempty"` // 满足任一条件则显示
	Hide []DisplayCondition `json:"hide,omitempty"` // 满足任一条件则隐藏
}

// DisplayCondition 单条显示条件
type DisplayCondition struct {
	Field    string      `json:"field"`    // 依赖的参数名
	Operator string      `json:"operator"` // 操作符：eq/neq/gt/gte/lt/lte/in/notIn/regex/exists/isEmpty
	Value    interface{} `json:"value"`    // 比较值
}

// ======================== Items / Binary 数据流模型（V2.0）========================

// Item 是节点间传递的最小数据单元（对标 n8n 的 INodeExecutionData）。
// 一个节点的输出是 []Item，类似数据库查询返回多行。
// JSON 字段存轻量级结构化数据，Binary 字段引用大文件。
type Item struct {
	// JSON 结构化数据通道（轻量，直接随 Item 序列化传递）
	// 单个 Item 的 JSON 序列化后不超过 16MB
	JSON map[string]interface{} `json:"json"`

	// Binary 文件数据通道（仅传递元数据+引用，不传原始字节）
	// key = 输出名称（对应 outputSchema 中的 name）
	// 单个 Item 的 binary 条目数不超过 100
	Binary map[string]*BinaryData `json:"binary,omitempty"`
}

// BinaryData 表示一个文件的元数据和存储引用。
// 永远不在 Item JSON 中嵌入原始文件字节——通过 StorageID 或 LocalPath 间接访问。
type BinaryData struct {
	// === 元数据（必填，随 Item 序列化传递）===
	MimeType string `json:"mimeType"` // MIME 类型，如 "text/csv", "application/json"
	FileName string `json:"fileName"` // 原始文件名（含扩展名）
	FileSize int64  `json:"fileSize"` // 文件大小（字节）

	// === 存储引用（二选一，由 Runner 负责管理）===
	// StorageID: 对象存储引用，格式由具体存储后端解释
	// 例如 "exec-{executionId}/{nodeId}/{fileName}" 或 "bucket/objectKey"
	StorageID string `json:"storageId,omitempty"`
	// LocalPath: 本地文件系统路径（仅执行进程内使用，不跨网络传递）
	LocalPath string `json:"localPath,omitempty"`
}

// NodeType 节点类型
type NodeType string

const (
	NodeTypeService NodeType = "SERVICE" // 普通服务节点（调用外部可执行程序）
	NodeTypeCode    NodeType = "CODE"    // Code 节点（用户内联代码）
)

// NodeOutput 节点输出定义（声明可被下游引用的输出）
type NodeOutput struct {
	Name        string `json:"name"`                  // 输出标识（对应 Items 中的 binary key）
	DisplayName string `json:"displayName,omitempty"` // 展示名
	Type        string `json:"type"`                  // 输出类型：file / json / text
	MimeType    string `json:"mimeType,omitempty"`    // MIME 类型（file 类型时填写）
	Description string `json:"description,omitempty"` // 输出描述
	Path        string `json:"path,omitempty"`        // 输出文件路径（向后兼容，V2.0 不再使用）
}

// DAGWorkflow DAG 工作流定义（顶层结构）
type DAGWorkflow struct {
	Version string            `json:"version"`          // 格式版本："2.0"
	Name    string            `json:"name"`             // 工作流名称
	Nodes   []DAGNode         `json:"nodes"`            // 节点列表
	Edges   []DAGEdge         `json:"edges"`            // 边列表
	Global  map[string]string `json:"global,omitempty"` // 全局变量
}

// DAGNode DAG 节点（Function-based 设计）
type DAGNode struct {
	ID   string `json:"id"`   // 节点唯一 ID
	Name string `json:"name"` // 节点名称

	// === 核心字段：Function → Service 映射 ===
	FunctionID        string             `json:"functionId"`                  // 功能 ID（必填）
	SelectedServiceID string             `json:"selectedServiceId,omitempty"` // 当前选中的服务 ID（可由运行时选择）
	Candidates        []CandidateService `json:"candidates,omitempty"`        // 候选服务列表（算法推荐）

	// === 向后兼容字段（已废弃）===
	// Deprecated: 使用 FunctionID + SelectedServiceID 代替
	ServiceID string `json:"serviceId,omitempty"` // 旧版：直接绑定服务（已废弃）

	// === 节点类型 ===
	NodeType    NodeType `json:"nodeType,omitempty"`    // 节点类型：SERVICE / CODE（默认 SERVICE）
	CodeContent string   `json:"codeContent,omitempty"` // Code 节点的用户代码（仅 nodeType=CODE 时使用）

	// === 执行配置（工作流编排用）===
	Runtime    string `json:"runtime,omitempty"`    // 执行运行时：python / java / go / shell
	Entrypoint string `json:"entrypoint,omitempty"` // 入口文件（如 main.py、Main.java）
	WorkDir    string `json:"workDir,omitempty"`    // 工作目录（默认 /work/code）

	Params  []NodeParam  `json:"params,omitempty"`  // 参数列表（来自 inputSchema）
	Outputs []NodeOutput `json:"outputs,omitempty"` // 输出定义列表（来自 outputSchema）

	// 执行控制
	Timeout     int  `json:"timeout,omitempty"`     // 超时秒数（默认 3600）
	RetryCount  int  `json:"retryCount,omitempty"`  // 重试次数（默认 0）
	RetryDelay  int  `json:"retryDelay,omitempty"`  // 重试延迟秒数（默认 5）
	IgnoreError bool `json:"ignoreError,omitempty"` // 是否忽略错误继续执行

	// 元数据收集（可选）
	CollectMetadata *bool `json:"collectMetadata,omitempty"` // 是否收集输出元数据
	PreviewSize     *int  `json:"previewSize,omitempty"`     // 预览数据大小限制（字节）
}

// CandidateService 候选服务（用于算法推荐）
type CandidateService struct {
	ServiceID string      `json:"serviceId"`          // 服务 ID
	Score     float64     `json:"score"`              // 推荐分数（0.0-1.0）
	Reason    string      `json:"reason,omitempty"`   // 推荐原因
	QoS       *ServiceQoS `json:"qos,omitempty"`      // QoS 指标
	Provider  string      `json:"provider,omitempty"` // 服务提供方
	Runtime   string      `json:"runtime,omitempty"`  // 运行时类型（Python/Java/Go）
}

// ServiceQoS 服务 QoS 指标
type ServiceQoS struct {
	Latency     float64 `json:"latency"`     // 平均延迟（ms）
	Throughput  float64 `json:"throughput"`  // 吞吐量（req/s）
	Reliability float64 `json:"reliability"` // 可靠性（0.0-1.0）
	Cost        float64 `json:"cost"`        // 综合性能评分（0-1，越小越好）
}

// GetCollectMetadata 获取元数据收集配置（默认 true）
func (n *DAGNode) GetCollectMetadata() bool {
	if n.CollectMetadata == nil {
		return true
	}
	return *n.CollectMetadata
}

// GetPreviewSize 获取预览大小（默认 10MB）
func (n *DAGNode) GetPreviewSize() int {
	if n.PreviewSize == nil {
		return 10 * 1024 * 1024
	}
	if *n.PreviewSize <= 0 {
		return 10 * 1024 * 1024
	}
	return *n.PreviewSize
}

// GetExecutableServiceID 获取可执行的服务 ID
// 优先级：SelectedServiceID > Candidates[0] > ServiceID(旧版兼容) > 报错
func (n *DAGNode) GetExecutableServiceID() (string, error) {
	// 1. 优先使用已选中的服务（新版）
	if n.SelectedServiceID != "" {
		return n.SelectedServiceID, nil
	}

	// 2. 如果有候选服务，使用分数最高的（算法推荐场景）
	if len(n.Candidates) > 0 {
		// 假设 Candidates 已按 Score 降序排列
		return n.Candidates[0].ServiceID, nil
	}

	// 3. 向后兼容：使用旧版 ServiceID 字段
	if n.ServiceID != "" {
		return n.ServiceID, nil
	}

	// 4. 错误：无可用服务
	return "", fmt.Errorf("node %s: no executable service (functionId=%s)", n.ID, n.FunctionID)
}

// SetSelectedService 设置选中的服务（算法推荐后调用）
func (n *DAGNode) SetSelectedService(serviceID string) {
	n.SelectedServiceID = serviceID
}

// HasCandidates 是否有候选服务（需要算法推荐）
func (n *DAGNode) HasCandidates() bool {
	return len(n.Candidates) > 0
}

// GetTopNCandidates 获取分数最高的 N 个候选服务
func (n *DAGNode) GetTopNCandidates(count int) []CandidateService {
	if count >= len(n.Candidates) {
		return n.Candidates
	}
	return n.Candidates[:count]
}

// GetRuntime 获取运行时类型（优先用 Runtime 字段，回退到候选服务的 Runtime）
func (n *DAGNode) GetRuntime() string {
	if n.Runtime != "" {
		return n.Runtime
	}
	if len(n.Candidates) > 0 && n.Candidates[0].Runtime != "" {
		return n.Candidates[0].Runtime
	}
	return "shell" // 默认 shell（直接执行 run.sh）
}

// GetEntrypoint 获取入口文件（默认 run.sh）
func (n *DAGNode) GetEntrypoint() string {
	if n.Entrypoint != "" {
		return n.Entrypoint
	}
	return "run.sh"
}

// GetWorkDir 获取工作目录（默认 /work/code）
func (n *DAGNode) GetWorkDir() string {
	if n.WorkDir != "" {
		return n.WorkDir
	}
	return "/work/code"
}

// BuildRunScript 生成 run.sh 内容（根据 Runtime 和 Entrypoint 自动构建执行命令）
func (n *DAGNode) BuildRunScript() string {
	rt := n.GetRuntime()
	entry := n.GetEntrypoint()

	// 构建参数字符串
	var paramParts []string
	for _, p := range n.Params {
		val := p.Value
		if val == nil {
			val = p.Default
		}
		if val == nil {
			continue
		}
		paramParts = append(paramParts, fmt.Sprintf("--%s %v", p.Name, val))
	}
	paramStr := ""
	if len(paramParts) > 0 {
		paramStr = " " + fmt.Sprintf("%s", joinStrings(paramParts, " "))
	}

	var cmd string
	switch rt {
	case "python":
		cmd = fmt.Sprintf("python3 %s%s", entry, paramStr)
	case "java":
		if entry == "run.sh" {
			cmd = fmt.Sprintf("bash %s%s", entry, paramStr)
		} else {
			cmd = fmt.Sprintf("java -jar %s%s", entry, paramStr)
		}
	case "go":
		cmd = fmt.Sprintf("./%s%s", entry, paramStr)
	default: // shell
		cmd = fmt.Sprintf("bash %s%s", entry, paramStr)
	}

	return fmt.Sprintf("#!/bin/bash\nset -e\ncd %s\necho \"[flowpipe] Executing: %s\"\n%s\necho \"[flowpipe] Execution completed\"",
		n.GetWorkDir(), cmd, cmd)
}

// joinStrings 简单的字符串拼接（避免导入 strings 包）
func joinStrings(parts []string, sep string) string {
	result := ""
	for i, p := range parts {
		if i > 0 {
			result += sep
		}
		result += p
	}
	return result
}

// DAGEdge DAG 边（定义节点间的数据流）
type DAGEdge struct {
	Source       string `json:"source"`                 // 源节点 ID
	Target       string `json:"target"`                 // 目标节点 ID
	SourceOutput string `json:"sourceOutput,omitempty"` // 源节点的输出名
	TargetInput  string `json:"targetInput,omitempty"`  // 目标节点的输入参数名

	// V2.0 字段（与 SourceOutput/TargetInput 等价，命名更清晰）
	OutputPort   string `json:"outputPort,omitempty"`   // 源节点输出端口名（V2.0：等价于 SourceOutput）
	TargetParam  string `json:"targetParam,omitempty"`  // 目标节点参数名（V2.0：等价于 TargetInput）
	SourceKey    string `json:"sourceKey,omitempty"`    // 源节点输出键名（V2.0：用于精确匹配）

	// 旧版兼容字段（保留以便向后兼容）
	SourcePort string `json:"sourcePort,omitempty"` // 源端口（旧版）
}
