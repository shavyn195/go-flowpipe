package engine

import (
	"fmt"
	"log"

	"github.com/shavyn195/go-flowpipe/internal/param"
)

// injectEdgeData 将上游节点输出数据注入到当前节点的参数中。
// 这是 n8n "变量传递链" 的核心实现：
// - 上游节点的 outputKey 通过 DAGEdge.TargetParam 映射到下游节点的参数
// - 支持自动类型转换（文件引用、JSON 值、字符串等）
// - 支持 sourceKey 与 targetKey 之间的语义映射
func (e *DAGEngine) injectEdgeData(node *param.DAGNode) error {
	inEdges := e.graph.GetInEdges(node.ID)
	if len(inEdges) == 0 {
		return nil // 无上游，无需注入
	}

	e.logVerbose("节点 %s: 注入 %d 条边输入", node.ID, len(inEdges))

	for i := range node.Params {
		p := &node.Params[i]
		if !p.FromEdge {
			continue
		}

		// 找到与此参数关联的边
		var matchedEdge *param.DAGEdge
		for j, edge := range inEdges {
			// 匹配方式 1：TargetParam 等于参数名（V2.0 精确匹配）
			if edge.TargetParam == p.Name {
				matchedEdge = &inEdges[j]
				break
			}
			// 匹配方式 2：TargetInput 等于参数名（V1.0 兼容字段）
			if edge.TargetParam == "" && edge.TargetInput == p.Name {
				matchedEdge = &inEdges[j]
				break
			}
		}

		if matchedEdge == nil {
			// 未找到匹配的边，若必填则报错
			if p.Required {
				return fmt.Errorf("节点 %s: 必填的边参数 %q 没有匹配的上游边", node.ID, p.Name)
			}
			e.logVerbose("节点 %s: 边参数 %q 无匹配上游边，跳过", node.ID, p.Name)
			continue
		}

		// 获取上游节点结果
		e.nodeResultsMu.RLock()
		upstreamResult, exists := e.nodeResults[matchedEdge.Source]
		e.nodeResultsMu.RUnlock()

		if !exists {
			return fmt.Errorf("节点 %s: 上游节点 %s 结果未找到", node.ID, matchedEdge.Source)
		}

		// 获取上游输出 key
		// 优先级: SourceKey > OutputPort > SourceOutput（V1.0 兼容）
		sourceKey := matchedEdge.SourceKey
		if sourceKey == "" {
			sourceKey = matchedEdge.OutputPort
		}
		if sourceKey == "" {
			sourceKey = matchedEdge.SourceOutput
		}

		value, err := upstreamResult.GetOutput(sourceKey)
		if err != nil {
			return fmt.Errorf("节点 %s: 从节点 %s 获取上游输出 %q 失败: %w",
				node.ID, matchedEdge.Source, sourceKey, err)
		}

		// V2.1: value 可能为 nil（表示上游没有该输出，未必是错误）
		if value == nil {
			if p.Required {
				return fmt.Errorf("节点 %s: 必填的边参数 %q 从上游节点 %s 输出 %q 收到 nil",
					node.ID, p.Name, matchedEdge.Source, sourceKey)
			}
			e.logVerbose("节点 %s: 边参数 %q 从上游收到 nil，跳过", node.ID, p.Name)
			continue
		}

		// 根据参数类型和值类型进行类型转换
		injectedValue, err := convertEdgeValue(p, value)
		if err != nil {
			return fmt.Errorf("节点 %s: 转换边参数 %q 的值失败: %w", node.ID, p.Name, err)
		}

		p.Value = injectedValue
		e.logVerbose("节点 %s: 从上游 %s/%s 注入参数 %q",
			node.ID, matchedEdge.Source, sourceKey, p.Name)
	}

	return nil
}

// convertEdgeValue 根据目标参数类型转换上游传入的值
func convertEdgeValue(p *param.NodeParam, value interface{}) (interface{}, error) {
	// 若是 BinaryData 文件引用且目标参数也是 file 类型，直接传递
	if bd, ok := value.(*param.BinaryData); ok {
		if p.Type == param.ParamTypeFile {
			return bd, nil
		}
		// 不是 file 参数，用文件名作为字符串
		return bd.FileName, nil
	}

	// 其他情况：按参数类型处理
	switch p.Type {
	case param.ParamTypeString:
		return toString(value), nil
	case param.ParamTypeNumber:
		f, ok := toFloat64Ptr(value)
		if !ok {
			return nil, fmt.Errorf("cannot convert %v to number", value)
		}
		return f, nil
	case param.ParamTypeBoolean:
		b, ok := toBoolPtr(value)
		if !ok {
			return nil, fmt.Errorf("cannot convert %v to boolean", value)
		}
		return b, nil
	case param.ParamTypeOptions, param.ParamTypeJSON, param.ParamTypeCollection:
		return value, nil
	case param.ParamTypeMultiOptions:
		return value, nil
	case param.ParamTypeFile:
		// 字符串形式的文件路径
		return value, nil
	default:
		return value, nil
	}
}

// toString 安全地将 interface{} 转换为 string
func toString(v interface{}) string {
	if v == nil {
		return ""
	}
	switch val := v.(type) {
	case string:
		return val
	case fmt.Stringer:
		return val.String()
	default:
		return fmt.Sprintf("%v", v)
	}
}

// toFloat64Ptr 安全地将 interface{} 转换为 float64（返回 ok 标志）
func toFloat64Ptr(v interface{}) (float64, bool) {
	switch val := v.(type) {
	case float64:
		return val, true
	case float32:
		return float64(val), true
	case int:
		return float64(val), true
	case int32:
		return float64(val), true
	case int64:
		return float64(val), true
	case string:
		var f float64
		_, err := fmt.Sscanf(val, "%f", &f)
		if err != nil {
			return 0, false
		}
		return f, true
	}
	return 0, false
}

// toBoolPtr 安全地将 interface{} 转换为 bool
func toBoolPtr(v interface{}) (bool, bool) {
	switch val := v.(type) {
	case bool:
		return val, true
	case string:
		if val == "true" || val == "1" || val == "yes" {
			return true, true
		}
		if val == "false" || val == "0" || val == "no" {
			return false, true
		}
	}
	return false, false
}

// logInjectDebug 调试日志（仅 verbose 模式）
func (e *DAGEngine) logInjectDebug(format string, args ...interface{}) {
	if e.verbose {
		log.Printf("[dag-engine/inject] "+format, args...)
	}
}
