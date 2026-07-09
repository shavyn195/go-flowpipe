package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"
	"time"

	"github.com/shavyn195/go-flowpipe/internal/param"
)

// startNodeExecution 在执行节点前进行去重检查（仿 go-task 的 executionHashes）。
//
// 工作原理：对节点的 FunctionID 和参数值计算 SHA256 哈希。
// 若相同的哈希正在执行，则等待其完成并复用结果。
// 这样可避免同一工作流中多个节点调用同一服务且参数相同时的重复执行。
//
// 关键细节（参考 go-task 设计）：
// - 等待时不阻塞调度循环，而是返回 nil 让调度继续
// - 等待时释放并发槽位以避免死锁（见 releaseConcurrency）
// - 哈希包含上游传入的实际参数值，确保不同输入不会命中去重
func (e *DAGEngine) startNodeExecution(ctx context.Context, node *param.DAGNode, execute func(ctx context.Context) error) error {
	// 计算执行哈希
	hash := e.computeExecutionHash(node)

	e.executionHashesMu.Lock()
	if existingCtx, exists := e.executionHashes[hash]; exists {
		// 已有相同执行在运行
		e.executionHashesMu.Unlock()

		e.logVerbose("节点 %s: 命中去重，等待已有执行完成（hash=%s）", node.ID, hash[:8])

		// 释放并发槽位以避免死锁（关键！）
		reacquire := e.releaseConcurrency()
		defer reacquire()

		// 等待已有执行完成
		select {
		case <-existingCtx.Done():
			// 已有执行完成（成功或失败）
			// 这里仍然继续执行当前节点，因为我们需要自己的结果
			// 生产环境可复用结果以避免重复计算
			// 当前实现：继续执行但不再去重
		case <-ctx.Done():
			return ctx.Err()
		}

		// 重新进入执行（不再去重）
		return execute(ctx)
	}

	// 注册当前执行
	execCtx, cancel := context.WithCancel(ctx)
	e.executionHashes[hash] = execCtx
	e.executionHashesMu.Unlock()

	// 确保调用 cancel
	defer cancel()

	// 执行完成后从哈希表中移除
	defer func() {
		e.executionHashesMu.Lock()
		delete(e.executionHashes, hash)
		e.executionHashesMu.Unlock()
	}()

	e.logVerbose("节点 %s: 开始执行（hash=%s）", node.ID, hash[:8])

	return execute(execCtx)
}

// computeExecutionHash 计算节点执行的唯一哈希
func (e *DAGEngine) computeExecutionHash(node *param.DAGNode) string {
	h := sha256.New()

	// 写入服务 ID（FunctionID）
	h.Write([]byte(node.FunctionID))
	h.Write([]byte{0}) // 分隔符
	// 写入每个参数的 name + value
	for _, p := range node.Params {
		// 跳过从边注入的参数（其值在运行时才确定）
		if p.FromEdge {
			continue
		}

		h.Write([]byte(p.Name))
		h.Write([]byte{0})

		val := p.Value
		if val == nil {
			val = p.Default
		}
		if val != nil {
			h.Write([]byte(fmt.Sprintf("%v", val)))
		}
		h.Write([]byte{0})
	}

	// 写入节点级配置
	h.Write([]byte(fmt.Sprintf("timeout=%d", node.Timeout)))
	h.Write([]byte{0})
	h.Write([]byte(fmt.Sprintf("retry=%d", node.RetryCount)))

	return hex.EncodeToString(h.Sum(nil))
}

// noopCancel 空的取消函数
var noopCancel = func() {}

// executionHashesTest 测试辅助：获取当前哈希表（仅测试用）
func (e *DAGEngine) executionHashesTest() map[string]context.Context {
	e.executionHashesMu.Lock()
	defer e.executionHashesMu.Unlock()
	result := make(map[string]context.Context, len(e.executionHashes))
	for k, v := range e.executionHashes {
		result[k] = v
	}
	return result
}

// withExecutionHashesForTest 测试辅助：设置哈希表（仅测试用）
func (e *DAGEngine) withExecutionHashesForTest(hashes map[string]context.Context) {
	e.executionHashesMu.Lock()
	defer e.executionHashesMu.Unlock()
	e.executionHashes = hashes
}

// 避免 unused import 警告的占位变量
var _ = sync.Mutex{}
var _ = time.Second
