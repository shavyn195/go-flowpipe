package engine

import (
	"fmt"

	"github.com/shavyn195/go-flowpipe/internal/param"
)

// DAGGraph DAG 图（双向邻接表，仿 n8n connectionsBySourceNode / connectionsByDestinationNode）
type DAGGraph struct {
	nodes    map[string]*param.DAGNode  // 节点 ID -> 节点
	outEdges map[string][]param.DAGEdge // 源 ID -> 出边列表
	inEdges  map[string][]param.DAGEdge // 目标 ID -> 入边列表
	inDegree map[string]int             // 入度表（Kahn 算法用）
}

// NewDAGGraph 从 DAGWorkflow 构建
func NewDAGGraph(wf *param.DAGWorkflow) (*DAGGraph, error) {
	g := &DAGGraph{
		nodes:    make(map[string]*param.DAGNode),
		outEdges: make(map[string][]param.DAGEdge),
		inEdges:  make(map[string][]param.DAGEdge),
		inDegree: make(map[string]int),
	}

	// 注册节点
	for i := range wf.Nodes {
		node := &wf.Nodes[i]
		if _, exists := g.nodes[node.ID]; exists {
			return nil, fmt.Errorf("duplicate node ID: %s", node.ID)
		}
		g.nodes[node.ID] = node
		g.inDegree[node.ID] = 0
	}

	// 注册边
	for _, edge := range wf.Edges {
		if _, ok := g.nodes[edge.Source]; !ok {
			return nil, fmt.Errorf("edge source node not found: %s", edge.Source)
		}
		if _, ok := g.nodes[edge.Target]; !ok {
			return nil, fmt.Errorf("edge target node not found: %s", edge.Target)
		}
		g.outEdges[edge.Source] = append(g.outEdges[edge.Source], edge)
		g.inEdges[edge.Target] = append(g.inEdges[edge.Target], edge)
		g.inDegree[edge.Target]++
	}

	// 环检测
	if err := g.detectCycle(); err != nil {
		return nil, err
	}

	return g, nil
}

// detectCycle 检测环（Kahn 算法副产品）
func (g *DAGGraph) detectCycle() error {
	inDegree := make(map[string]int, len(g.inDegree))
	for k, v := range g.inDegree {
		inDegree[k] = v
	}

	queue := make([]string, 0, len(g.nodes))
	for id, deg := range inDegree {
		if deg == 0 {
			queue = append(queue, id)
		}
	}

	visited := 0
	for len(queue) > 0 {
		nodeID := queue[0]
		queue = queue[1:]
		visited++

		for _, edge := range g.outEdges[nodeID] {
			inDegree[edge.Target]--
			if inDegree[edge.Target] == 0 {
				queue = append(queue, edge.Target)
			}
		}
	}

	if visited != len(g.nodes) {
		return fmt.Errorf("workflow contains a cycle (visited %d/%d nodes)", visited, len(g.nodes))
	}
	return nil
}

// GetReadyNodes 获取当前可执行的节点（所有依赖都已完成、自身未完成）
func (g *DAGGraph) GetReadyNodes(completed map[string]bool) []*param.DAGNode {
	var ready []*param.DAGNode
	for id, node := range g.nodes {
		if completed[id] {
			continue
		}
		allDepsCompleted := true
		for _, edge := range g.inEdges[id] {
			if !completed[edge.Source] {
				allDepsCompleted = false
				break
			}
		}
		if allDepsCompleted {
			ready = append(ready, node)
		}
	}
	return ready
}

// GetNode 按 ID 获取节点
func (g *DAGGraph) GetNode(id string) (*param.DAGNode, bool) {
	n, ok := g.nodes[id]
	return n, ok
}

// GetInEdges 获取目标节点的所有入边
func (g *DAGGraph) GetInEdges(nodeID string) []param.DAGEdge {
	return g.inEdges[nodeID]
}

// GetOutEdges 获取源节点的所有出边
func (g *DAGGraph) GetOutEdges(nodeID string) []param.DAGEdge {
	return g.outEdges[nodeID]
}

// NodeCount 返回节点总数
func (g *DAGGraph) NodeCount() int {
	return len(g.nodes)
}

// TopologicalOrder 返回完整的拓扑排序序列（用于调试 / 日志）
func (g *DAGGraph) TopologicalOrder() []string {
	inDegree := make(map[string]int, len(g.inDegree))
	for k, v := range g.inDegree {
		inDegree[k] = v
	}

	queue := make([]string, 0, len(g.nodes))
	for id, deg := range inDegree {
		if deg == 0 {
			queue = append(queue, id)
		}
	}

	var order []string
	for len(queue) > 0 {
		nodeID := queue[0]
		queue = queue[1:]
		order = append(order, nodeID)

		for _, edge := range g.outEdges[nodeID] {
			inDegree[edge.Target]--
			if inDegree[edge.Target] == 0 {
				queue = append(queue, edge.Target)
			}
		}
	}

	return order
}
