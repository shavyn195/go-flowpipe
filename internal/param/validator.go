package param

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
)

// ValidateParam 校验单个参数
func ValidateParam(p *NodeParam) error {
	// 来自边连接的参数，运行时注入，跳过校验
	if p.FromEdge {
		return nil
	}

	// 必填检查
	if p.Required && p.Value == nil && p.Default == nil {
		return fmt.Errorf("required parameter %q is empty", p.Name)
	}

	// 取实际值（先 Value，后 Default）
	value := p.Value
	if value == nil {
		value = p.Default
	}
	if value == nil {
		return nil // 非必填且无值，跳过
	}

	// 按类型校验
	switch p.Type {
	case ParamTypeNumber:
		return validateNumber(value, p.TypeOptions)
	case ParamTypeString:
		return validateString(value, p.TypeOptions)
	case ParamTypeBoolean:
		return validateBoolean(value)
	case ParamTypeOptions:
		return validateOptions(value, p.Options)
	case ParamTypeMultiOptions:
		return validateMultiOptions(value, p.Options)
	case ParamTypeFile:
		return validateFile(value, p.TypeOptions)
	case ParamTypeJSON:
		return validateJSON(value, p.TypeOptions)
	case ParamTypeCollection:
		return validateCollection(p.Children)
	default:
		if p.Type == "" {
			// workflow.json 中缺失 type 字段，跳过严格校验
			return nil
		}
		return fmt.Errorf("unknown parameter type: %s", p.Type)
	}
}

// ValidateAllNodeParams 校验所有节点的参数
func ValidateAllNodeParams(nodes []DAGNode) error {
	var errs []string

	for _, node := range nodes {
		for _, p := range node.Params {
			if err := ValidateParam(&p); err != nil {
				errs = append(errs, fmt.Sprintf("node[%s].param[%s]: %v", node.ID, p.Name, err))
			}
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("parameter validation errors:\n%s", strings.Join(errs, "\n"))
	}
	return nil
}

// validateNumber 校验 number 参数
func validateNumber(value interface{}, opts *TypeConstraints) error {
	num, ok := toFloat64(value)
	if !ok {
		return fmt.Errorf("expected number, got %T", value)
	}
	if opts != nil {
		if opts.MinValue != nil && num < *opts.MinValue {
			return fmt.Errorf("value %v is less than minimum %v", num, *opts.MinValue)
		}
		if opts.MaxValue != nil && num > *opts.MaxValue {
			return fmt.Errorf("value %v is greater than maximum %v", num, *opts.MaxValue)
		}
	}
	return nil
}

// validateString 校验 string 参数
func validateString(value interface{}, opts *TypeConstraints) error {
	str, ok := value.(string)
	if !ok {
		return fmt.Errorf("expected string, got %T", value)
	}
	if opts != nil {
		if opts.MinLength != nil && len(str) < *opts.MinLength {
			return fmt.Errorf("string length %d is less than minimum %d", len(str), *opts.MinLength)
		}
		if opts.MaxLength != nil && len(str) > *opts.MaxLength {
			return fmt.Errorf("string length %d exceeds maximum %d", len(str), *opts.MaxLength)
		}
		if opts.Pattern != "" {
			re, err := regexp.Compile(opts.Pattern)
			if err != nil {
				return fmt.Errorf("invalid pattern %q: %w", opts.Pattern, err)
			}
			if !re.MatchString(str) {
				return fmt.Errorf("string %q does not match pattern %q", str, opts.Pattern)
			}
		}
	}
	return nil
}

// validateBoolean 校验 boolean 参数
func validateBoolean(value interface{}) error {
	if _, ok := value.(bool); !ok {
		return fmt.Errorf("expected boolean, got %T", value)
	}
	return nil
}

// validateOptions 校验单选参数
func validateOptions(value interface{}, options []ParamOption) error {
	for _, opt := range options {
		if fmt.Sprintf("%v", opt.Value) == fmt.Sprintf("%v", value) {
			return nil
		}
	}
	return fmt.Errorf("value %v not in options", value)
}

// validateMultiOptions 校验多选参数
func validateMultiOptions(value interface{}, options []ParamOption) error {
	items, ok := toStringSlice(value)
	if !ok {
		return fmt.Errorf("expected string slice for multiOptions, got %T", value)
	}

	optMap := make(map[string]bool, len(options))
	for _, opt := range options {
		optMap[fmt.Sprintf("%v", opt.Value)] = true
	}

	for _, item := range items {
		if !optMap[item] {
			return fmt.Errorf("value %q not in options", item)
		}
	}
	return nil
}

// validateFile 校验 file 参数
func validateFile(value interface{}, opts *TypeConstraints) error {
	// file 参数的值可以是 BinaryData、文件名字符串或数组
	// 运行时由 executor 处理，这里仅做基本存在性检查
	if value == nil {
		return nil
	}
	return nil
}

// validateJSON 校验 JSON 参数
func validateJSON(value interface{}, opts *TypeConstraints) error {
	if opts != nil && opts.JSONSchema != "" {
		// JSON Schema 校验需要额外依赖，这里仅做基本检查
		// 完整的 JSON Schema 校验建议在前端或独立服务中完成
	}
	// 检查是否可序列化
	_, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("value cannot be marshaled to JSON: %w", err)
	}
	return nil
}

// validateCollection 校验嵌套集合参数
func validateCollection(children []NodeParam) error {
	for _, child := range children {
		if err := ValidateParam(&child); err != nil {
			return fmt.Errorf("collection child %q: %w", child.Name, err)
		}
		// 递归校验
		if child.Type == ParamTypeCollection {
			if err := validateCollection(child.Children); err != nil {
				return err
			}
		}
	}
	return nil
}
