package engine

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/shavyn195/go-flowpipe/internal/param"
	"golang.org/x/sync/errgroup"
)

// scheduleAndExecute 是 Kahn 拓扑排序调度循环 + errgroup 并行执行
func (e *DAGEngine) scheduleAndExecute(ctx context.Context, graph *DAGGraph) (*ExecutionResult, error) {
	completed := make(map[string]bool)
	failed := make(map[string]string)
	total := graph.NodeCount()

	var completedMu sync.Mutex

	for {
		// 检查 context 是否已取消
		if err := ctx.Err(); err != nil {
			return &ExecutionResult{FailedNodes: failed}, fmt.Errorf("execution cancelled: %w", err)
		}

		// 所有节点处理完毕
		completedMu.Lock()
		doneCount := len(completed) + len(failed)
		completedMu.Unlock()
		if doneCount >= total {
			break
		}

		// 获取就绪节点
		completedMu.Lock()
		readyNodes := graph.GetReadyNodes(completed)
		completedMu.Unlock()

		if len(readyNodes) == 0 {
			if len(failed) > 0 {
				break // 失败节点导致下游无法执行，正常退出
			}
			return &ExecutionResult{FailedNodes: failed},
				fmt.Errorf("deadlock: no ready nodes but workflow not complete (%d/%d)", doneCount, total)
		}

		e.logVerbose("scheduling %d ready nodes", len(readyNodes))

		// 并行执行就绪节点（errgroup + failfast）
		g, gCtx := errgroup.WithContext(ctx)

		for _, node := range readyNodes {
			node := node // 捕获循环变量
			g.Go(func() error {
				// 占用并发槽位（仿 go-task）
				release := e.acquireConcurrency()
				defer release()

				// 去重检查（仿 go-task executionHashes）
				return e.startNodeExecution(gCtx, node, func(execCtx context.Context) error {
					// 将上游数据注入参数（n8n 变量传递链）
					if err := e.injectEdgeData(node); err != nil {
						return e.handleNodeError(node, err, &completedMu, completed, failed)
					}

					// 执行节点
					result, err := e.executeNode(execCtx, node)

					if err != nil {
						return e.handleNodeError(node, err, &completedMu, completed, failed)
					}

					// 存储结果
					e.nodeResultsMu.Lock()
					e.nodeResults[node.ID] = result
					e.nodeResultsMu.Unlock()

					completedMu.Lock()
					completed[node.ID] = true
					completedMu.Unlock()

					return nil
				})
			})
		}

		if err := g.Wait(); err != nil {
			if e.failfast {
				return &ExecutionResult{FailedNodes: failed}, err
			}
			// 非 failfast 模式：继续执行
		}
	}

	if len(failed) > 0 {
		return &ExecutionResult{FailedNodes: failed},
			fmt.Errorf("workflow execution failed: %d/%d nodes failed", len(failed), total)
	}

	return &ExecutionResult{FailedNodes: failed}, nil
}

// handleNodeError 处理节点执行错误
func (e *DAGEngine) handleNodeError(node *param.DAGNode, err error, mu *sync.Mutex, completed map[string]bool, failed map[string]string) error {
	if node.IgnoreError {
		e.logVerbose("node %s error ignored: %v", node.ID, err)
		mu.Lock()
		completed[node.ID] = true
		mu.Unlock()
		return nil
	}

	mu.Lock()
	failed[node.ID] = err.Error()
	mu.Unlock()

	if e.failfast {
		return err
	}
	return nil
}

// executeNode 执行单个节点（带超时 + 重试 + 状态上报）
func (e *DAGEngine) executeNode(ctx context.Context, node *param.DAGNode) (*NodeResult, error) {
	// 节点级超时
	timeout := time.Duration(node.Timeout) * time.Second
	if timeout == 0 {
		timeout = time.Hour // 默认 1 小时
	}
	nodeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// 上报节点开始
	e.reportStatus(NodeStarted, node.ID, nil)

	retryCount := node.RetryCount
	retryDelay := time.Duration(node.RetryDelay) * time.Second
	if retryDelay == 0 {
		retryDelay = 5 * time.Second
	}

	var lastErr error
	var lastResult *NodeResult
	for attempt := 0; attempt <= retryCount; attempt++ {
		if attempt > 0 {
			e.logVerbose("node %s: retry %d/%d after %v", node.ID, attempt, retryCount, retryDelay)
			e.reportStatus(NodeRetrying, node.ID, nil)

			select {
			case <-nodeCtx.Done():
				return nil, nodeCtx.Err()
			case <-time.After(retryDelay):
			}
			// 指数退避
			retryDelay = retryDelay * 2
		}

		result, err := e.doExecuteNode(nodeCtx, node)
		if err == nil {
			lastResult = result
			// 上报节点完成（含 inputData 和 qos）
			e.reportNodeCompleted(node, result)
			return result, nil
		}
		lastErr = err
		lastResult = result
		e.logVerbose("node %s attempt %d failed: %v", node.ID, attempt, err)
	}

	// 上报节点失败（含错误信息）
	e.reportNodeFailed(node, lastResult, lastErr)
	return nil, fmt.Errorf("node %s failed after %d attempts: %w", node.ID, retryCount+1, lastErr)
}

// doExecuteNode 实际执行节点（委托给 NodeExecutor）
func (e *DAGEngine) doExecuteNode(ctx context.Context, node *param.DAGNode) (*NodeResult, error) {
	// 使用注入的 NodeExecutor（策略模式）
	executor := e.nodeExecutor
	if executor == nil {
		// 默认使用本地执行器（向后兼容）
		executor = &LocalNodeExecutor{
			BaseDir:       e.baseDir,
			DryRun:        e.dryRun,
			Verbose:       e.verbose,
			EnvPrefix:     e.envPrefix,
			DefaultBucket: e.defaultBucket,
			ExecutionID:   e.executionID,
		}
	}

	e.reportStatus(NodeExecuting, node.ID, nil)
	return executor.ExecuteNode(ctx, node)
}

// collectOutputMetadata 收集输出文件元数据
func collectOutputMetadata(path string, previewSize int) *OutputMetadata {
	meta := &OutputMetadata{
		Path: path,
	}

	info, err := os.Stat(path)
	if err != nil {
		meta.Extra = map[string]interface{}{"error": err.Error()}
		return meta
	}

	meta.Size = info.Size()
	meta.IsDir = info.IsDir()
	meta.ModTime = info.ModTime().Format(time.RFC3339)

	ext := filepath.Ext(path)
	meta.Extension = ext

	// 简单的文件类型推断
	switch ext {
	case ".csv":
		meta.FileType = "text/csv"
	case ".json":
		meta.FileType = "application/json"
	case ".txt":
		meta.FileType = "text/plain"
	case ".xlsx", ".xls":
		meta.FileType = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
	case ".parquet":
		meta.FileType = "application/parquet"
	default:
		meta.FileType = "application/octet-stream"
	}

	if info.IsDir() {
		entries, err := os.ReadDir(path)
		if err == nil {
			meta.FileCount = len(entries)
		}
		meta.FileType = "directory"
	}

	// 预览数据（大小受限）
	if !info.IsDir() && info.Size() > 0 && previewSize > 0 {
		data, err := os.ReadFile(path)
		if err == nil {
			if len(data) > previewSize {
				data = data[:previewSize]
			}
			meta.Preview = string(data)
		}
	}

	return meta
}
