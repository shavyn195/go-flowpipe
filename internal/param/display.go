package param

import (
	"fmt"
	"regexp"
)

// EvaluateDisplayRules 评估参数条件显示规则（仿 n8n displayOptions）。
// 返回 true 表示该参数应当显示，false 表示隐藏。
// allParams 为同级所有参数的 name→value 映射。
func EvaluateDisplayRules(p *NodeParam, allParams map[string]interface{}) bool {
	if p.DisplayRules == nil {
		return true // 无规则，默认显示
	}

	// show 规则：满足任一条件则显示
	if len(p.DisplayRules.Show) > 0 {
		for _, cond := range p.DisplayRules.Show {
			if evaluateCondition(cond, allParams) {
				return true
			}
		}
		return false // 有 show 规则但都不满足，隐藏
	}

	// hide 规则：满足任一条件则隐藏
	if len(p.DisplayRules.Hide) > 0 {
		for _, cond := range p.DisplayRules.Hide {
			if evaluateCondition(cond, allParams) {
				return false
			}
		}
	}

	return true
}

// BuildParamValueMap 将参数列表转换为 name→value 映射（供 displayRules 求值）
func BuildParamValueMap(params []NodeParam) map[string]interface{} {
	m := make(map[string]interface{}, len(params))
	for _, p := range params {
		if p.Value != nil {
			m[p.Name] = p.Value
		} else if p.Default != nil {
			m[p.Name] = p.Default
		}
	}
	return m
}

// evaluateCondition 评估单条显示条件
func evaluateCondition(cond DisplayCondition, params map[string]interface{}) bool {
	fieldValue, exists := params[cond.Field]

	switch cond.Operator {
	case "eq":
		return exists && fmt.Sprintf("%v", fieldValue) == fmt.Sprintf("%v", cond.Value)
	case "neq":
		return !exists || fmt.Sprintf("%v", fieldValue) != fmt.Sprintf("%v", cond.Value)
	case "gt":
		fv, ok1 := toFloat64(fieldValue)
		cv, ok2 := toFloat64(cond.Value)
		return ok1 && ok2 && fv > cv
	case "gte":
		fv, ok1 := toFloat64(fieldValue)
		cv, ok2 := toFloat64(cond.Value)
		return ok1 && ok2 && fv >= cv
	case "lt":
		fv, ok1 := toFloat64(fieldValue)
		cv, ok2 := toFloat64(cond.Value)
		return ok1 && ok2 && fv < cv
	case "lte":
		fv, ok1 := toFloat64(fieldValue)
		cv, ok2 := toFloat64(cond.Value)
		return ok1 && ok2 && fv <= cv
	case "in":
		arr, ok := toInterfaceSlice(cond.Value)
		if !ok {
			return false
		}
		for _, item := range arr {
			if fmt.Sprintf("%v", item) == fmt.Sprintf("%v", fieldValue) {
				return true
			}
		}
		return false
	case "notIn":
		arr, ok := toInterfaceSlice(cond.Value)
		if !ok {
			return true
		}
		for _, item := range arr {
			if fmt.Sprintf("%v", item) == fmt.Sprintf("%v", fieldValue) {
				return false
			}
		}
		return true
	case "regex":
		str, ok := fieldValue.(string)
		pattern, ok2 := cond.Value.(string)
		if !ok || !ok2 {
			return false
		}
		matched, _ := regexp.MatchString(pattern, str)
		return matched
	case "exists":
		return exists
	case "isEmpty":
		return !exists || isNilOrEmpty(fieldValue)
	default:
		return false
	}
}
