package engine

import (
	"testing"

	"github.com/shavyn195/go-flowpipe/internal/param"
)

// TestNewDAGEngine 测试引擎创建及默认值
func TestNewDAGEngine(t *testing.T) {
	e := NewDAGEngine()
	if e == nil {
		t.Fatal("expected non-nil engine")
	}
	if !e.failfast {
		t.Error("expected failfast=true by default")
	}
	if e.envPrefix != "WORKFLOW_" {
		t.Errorf("expected envPrefix=WORKFLOW_, got %s", e.envPrefix)
	}
	if e.defaultBucket != "workflow-data" {
		t.Errorf("expected defaultBucket=workflow-data, got %s", e.defaultBucket)
	}
}

// TestNewDAGEngineWithOptions 测试 Functional Options
func TestNewDAGEngineWithOptions(t *testing.T) {
	e := NewDAGEngine(
		WithConcurrency(4),
		WithVerbose(true),
		WithDryRun(true),
		WithEnvPrefix("FLOWPIPE_"),
		WithDefaultBucket("test-bucket"),
	)
	if e.concurrencySemaphore == nil {
		t.Error("expected concurrency semaphore to be set")
	}
	if cap(e.concurrencySemaphore) != 4 {
		t.Errorf("expected semaphore cap=4, got %d", cap(e.concurrencySemaphore))
	}
	if !e.verbose {
		t.Error("expected verbose=true")
	}
	if !e.dryRun {
		t.Error("expected dryRun=true")
	}
	if e.envPrefix != "FLOWPIPE_" {
		t.Errorf("expected envPrefix=FLOWPIPE_, got %s", e.envPrefix)
	}
	if e.defaultBucket != "test-bucket" {
		t.Errorf("expected defaultBucket=test-bucket, got %s", e.defaultBucket)
	}
}

// TestDAGGraphBuildAndCycleDetection 测试 DAG 图构建及环检测
func TestDAGGraphBuildAndCycleDetection(t *testing.T) {
	// 正常 DAG
	wf := &param.DAGWorkflow{
		Version: "2.0",
		Name:    "test",
		Nodes: []param.DAGNode{
			{ID: "a", FunctionID: "svc-a"},
			{ID: "b", FunctionID: "svc-b"},
			{ID: "c", FunctionID: "svc-c"},
		},
		Edges: []param.DAGEdge{
			{Source: "a", Target: "b"},
			{Source: "b", Target: "c"},
		},
	}

	g, err := NewDAGGraph(wf)
	if err != nil {
		t.Fatalf("failed to build DAG: %v", err)
	}
	if g.NodeCount() != 3 {
		t.Errorf("expected 3 nodes, got %d", g.NodeCount())
	}

	order := g.TopologicalOrder()
	if len(order) != 3 {
		t.Errorf("expected topological order length 3, got %d", len(order))
	}
	if order[0] != "a" || order[1] != "b" || order[2] != "c" {
		t.Errorf("unexpected topological order: %v", order)
	}

	// 环检测
	cyclicWf := &param.DAGWorkflow{
		Version: "2.0",
		Name:    "cyclic",
		Nodes: []param.DAGNode{
			{ID: "a", FunctionID: "svc-a"},
			{ID: "b", FunctionID: "svc-b"},
		},
		Edges: []param.DAGEdge{
			{Source: "a", Target: "b"},
			{Source: "b", Target: "a"}, // 形成环
		},
	}
	_, err = NewDAGGraph(cyclicWf)
	if err == nil {
		t.Error("expected cycle detection error, got nil")
	}
}

// TestGetReadyNodes 测试获取就绪节点
func TestGetReadyNodes(t *testing.T) {
	wf := &param.DAGWorkflow{
		Nodes: []param.DAGNode{
			{ID: "a", FunctionID: "svc-a"},
			{ID: "b", FunctionID: "svc-b"},
			{ID: "c", FunctionID: "svc-c"},
		},
		Edges: []param.DAGEdge{
			{Source: "a", Target: "b"},
			{Source: "a", Target: "c"},
		},
	}

	g, _ := NewDAGGraph(wf)

	// 初始状态：只有 a 就绪
	ready := g.GetReadyNodes(map[string]bool{})
	if len(ready) != 1 || ready[0].ID != "a" {
		t.Errorf("expected only node 'a' to be ready, got %v", ready)
	}

	// a 完成后，b 和 c 就绪
	completed := map[string]bool{"a": true}
	ready = g.GetReadyNodes(completed)
	if len(ready) != 2 {
		t.Errorf("expected 2 ready nodes after 'a' completed, got %d", len(ready))
	}
}

// TestAcquireConcurrency 测试并发信号量
func TestAcquireConcurrency(t *testing.T) {
	e := NewDAGEngine(WithConcurrency(2))

	// 占用两个槽位
	release1 := e.acquireConcurrency()
	release2 := e.acquireConcurrency()

	// 第三个应当阻塞，通过 channel select 检查
	done := make(chan struct{})
	go func() {
		release3 := e.acquireConcurrency()
		defer release3()
		close(done)
	}()

	select {
	case <-done:
		t.Error("expected third acquire to block")
	default:
		// 期望：阻塞
	}

	// 释放一个槽位
	release1()

	// 现在第三个应当能获取到
	<-done

	// 清理
	release2()
}

// TestComputeExecutionHash 测试执行哈希
func TestComputeExecutionHash(t *testing.T) {
	e := NewDAGEngine()

	node1 := &param.DAGNode{
		ID:         "node1",
		FunctionID: "svc-a",
		Params: []param.NodeParam{
			{Name: "param1", Value: "value1"},
			{Name: "param2", Value: 42},
		},
	}

	node2 := &param.DAGNode{
		ID:         "node2", // 不同的 ID
		FunctionID: "svc-a", // 同一服务
		Params: []param.NodeParam{
			{Name: "param1", Value: "value1"},
			{Name: "param2", Value: 42},
		},
	}

	hash1 := e.computeExecutionHash(node1)
	hash2 := e.computeExecutionHash(node2)

	// 相同 FunctionID + 相同参数应产生相同哈希
	if hash1 != hash2 {
		t.Errorf("expected same hash for same function+params, got %s vs %s", hash1[:8], hash2[:8])
	}

	// 修改参数应产生不同哈希
	node2.Params[1].Value = 100
	hash3 := e.computeExecutionHash(node2)
	if hash1 == hash3 {
		t.Error("expected different hash when params changed")
	}
}

// TestExecutionResultGetOutput 测试 NodeResult.GetOutput
func TestExecutionResultGetOutput(t *testing.T) {
	r := &NodeResult{
		NodeID: "test",
		Items: []param.Item{
			{
				JSON: map[string]interface{}{
					"count": 42,
					"name":  "test",
				},
			},
		},
		Outputs: map[string]interface{}{
			"stdout": "hello",
		},
	}

	// 从 Items.JSON 取值
	val, err := r.GetOutput("count")
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if val != 42 {
		t.Errorf("expected 42, got %v", val)
	}

	// 从旧 Outputs 取值
	val, err = r.GetOutput("stdout")
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if val != "hello" {
		t.Errorf("expected 'hello', got %v", val)
	}

	// 不存在的输出（返回 nil, nil 而非 error）
	val, err = r.GetOutput("nonexistent")
	if err != nil {
		t.Errorf("expected nil error for optional output, got: %v", err)
	}
	if val != nil {
		t.Errorf("expected nil value, got %v", val)
	}
}
