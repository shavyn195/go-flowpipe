package engine

import "time"

// EngineOption 引擎配置选项接口（Functional Options 模式，仿 go-task）
type EngineOption interface {
	ApplyToEngine(e *DAGEngine)
}

// --- Concurrency 并发度选项 ---

type concurrencyOption struct{ n int }

func (o *concurrencyOption) ApplyToEngine(e *DAGEngine) {
	if o.n > 0 {
		e.concurrencySemaphore = make(chan struct{}, o.n)
	}
}

// WithConcurrency 设置最大并发度（0 表示无限制）
func WithConcurrency(n int) EngineOption { return &concurrencyOption{n} }

// --- Verbose 调试日志选项 ---

type verboseOption struct{ v bool }

func (o *verboseOption) ApplyToEngine(e *DAGEngine) { e.verbose = o.v }

// WithVerbose 开启详细日志（调试用）
func WithVerbose(v bool) EngineOption { return &verboseOption{v} }

// --- GlobalTimeout 全局超时选项 ---

type globalTimeoutOption struct{ d time.Duration }

func (o *globalTimeoutOption) ApplyToEngine(e *DAGEngine) { e.globalTimeout = o.d }

// WithGlobalTimeout 设置工作流全局超时时间
func WithGlobalTimeout(d time.Duration) EngineOption { return &globalTimeoutOption{d} }

// --- Failfast 快速失败选项 ---

type failfastOption struct{ f bool }

func (o *failfastOption) ApplyToEngine(e *DAGEngine) { e.failfast = o.f }

// WithFailfast 开启快速失败模式（任一节点失败则取消所有正在运行的节点）
func WithFailfast(f bool) EngineOption { return &failfastOption{f} }

// --- DryRun 干跑选项 ---

type dryRunOption struct{ d bool }

func (o *dryRunOption) ApplyToEngine(e *DAGEngine) { e.dryRun = o.d }

// WithDryRun 开启干跑模式（不实际执行命令，只打印日志）
func WithDryRun(d bool) EngineOption { return &dryRunOption{d} }

// --- WorkflowID / ExecutionID 选项 ---

type workflowIDOption struct{ id string }

func (o *workflowIDOption) ApplyToEngine(e *DAGEngine) { e.workflowID = o.id }

// WithWorkflowID 设置工作流 ID（用于状态上报）
func WithWorkflowID(id string) EngineOption { return &workflowIDOption{id} }

type executionIDOption struct{ id string }

func (o *executionIDOption) ApplyToEngine(e *DAGEngine) { e.executionID = o.id }

// WithExecutionID 设置执行 ID（用于状态上报、日志追踪）
func WithExecutionID(id string) EngineOption { return &executionIDOption{id} }

// --- Reporter 状态上报器选项 ---

type reporterOption struct{ r StatusReporter }

func (o *reporterOption) ApplyToEngine(e *DAGEngine) { e.reporter = o.r }

// WithReporter 设置状态上报器（SSE / 日志）
func WithReporter(r StatusReporter) EngineOption { return &reporterOption{r} }

// --- BaseDir 基础目录选项 ---

type baseDirOption struct{ dir string }

func (o *baseDirOption) ApplyToEngine(e *DAGEngine) { e.baseDir = o.dir }

// WithBaseDir 设置服务基础目录（services/ 所在的父目录）
func WithBaseDir(dir string) EngineOption { return &baseDirOption{dir} }

// --- NodeExecutor 节点执行器选项 ---

type nodeExecutorOption struct{ e NodeExecutor }

func (o *nodeExecutorOption) ApplyToEngine(e *DAGEngine) { e.nodeExecutor = o.e }

// WithNodeExecutor 设置节点执行器（策略模式）。
// 不设置时使用 LocalNodeExecutor（本地进程执行）。
func WithNodeExecutor(executor NodeExecutor) EngineOption { return &nodeExecutorOption{executor} }

// --- EnvPrefix 环境变量前缀选项 ---

type envPrefixOption struct{ prefix string }

func (o *envPrefixOption) ApplyToEngine(e *DAGEngine) {
	if o.prefix != "" {
		e.envPrefix = o.prefix
	}
}

// WithEnvPrefix 设置注入给服务进程的环境变量前缀。
// 默认 "WORKFLOW_"，服务通过 ${PREFIX}INPUT_DIR / ${PREFIX}OUTPUT_DIR / ${PREFIX}PARAMS 读取。
// 例如设置为 "APP_" 时，注入的环境变量为 APP_INPUT_DIR 等。
func WithEnvPrefix(prefix string) EngineOption { return &envPrefixOption{prefix} }

// --- DefaultBucket 默认存储桶选项 ---

type defaultBucketOption struct{ bucket string }

func (o *defaultBucketOption) ApplyToEngine(e *DAGEngine) { e.defaultBucket = o.bucket }

// WithDefaultBucket 设置默认存储桶名（用于从 StorageID 下载文件时）。
// 默认 "workflow-data"。
func WithDefaultBucket(bucket string) EngineOption { return &defaultBucketOption{bucket} }
