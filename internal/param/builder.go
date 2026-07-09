package param

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
)

// CommandArgs 命令参数构建结果
type CommandArgs struct {
	Substitutions  map[string]string // 命令模板占位符替换：{key} → value
	ExtraArgs      []string          // 额外命令行参数（--key value 形式）
	PositionalArgs []string          // 位置参数（按顺序追加到命令末尾，不带 --name 前缀）
	EnvVars        []string          // 环境变量（KEY=VALUE 形式）
}

// positionalArg 用于排序位置参数
type positionalArg struct {
	order int
	value string
}

// BuildCommandArgs 将节点参数转换为命令行参数。
// 该函数遍历节点的所有参数，根据 displayRules 过滤不可见参数，
// 然后将可见参数的值转换为命令模板占位符替换和额外命令行参数。
// 支持 positional 参数：当参数设置 Positional=true 时，按 PositionalOrder 顺序追加到命令末尾。
func BuildCommandArgs(params []NodeParam) (*CommandArgs, error) {
	args := &CommandArgs{
		Substitutions:  make(map[string]string),
		PositionalArgs: make([]string, 0),
	}

	// 构建参数值映射（用于 displayRules 求值）
	valueMap := BuildParamValueMap(params)

	// 收集位置参数用于排序
	var positionalArgs []positionalArg

	for _, p := range params {
		// 检查 displayRules
		if !EvaluateDisplayRules(&p, valueMap) {
			continue // 不可见的参数不传递给命令
		}

		// 获取实际值
		value := p.Value
		if value == nil {
			value = p.Default
		}
		if value == nil {
			continue // 无值跳过
		}

		// 将值转换为字符串表示
		strValue, err := paramValueToString(p.Type, value)
		if err != nil {
			return nil, fmt.Errorf("param %q: %w", p.Name, err)
		}

		// 1. 加入模板替换（用于 CommandTemplate 中的 {name} 占位符）
		args.Substitutions[p.Name] = strValue

		// 2. 根据参数类型决定传递方式
		if p.Positional {
			// 位置参数：收集后排序
			order := p.PositionalOrder
			if order < 0 {
				order = 0
			}
			positionalArgs = append(positionalArgs, positionalArg{order: order, value: strValue})
		} else if p.Type == ParamTypeCollection && len(p.Children) > 0 {
			// collection 类型展开为多个 --child_name value
			childArgs, err := flattenCollectionArgs(p.Children, valueMap)
			if err != nil {
				return nil, fmt.Errorf("param %q collection: %w", p.Name, err)
			}
			args.ExtraArgs = append(args.ExtraArgs, childArgs...)
		} else {
			// 默认：--name value 形式的额外参数
			args.ExtraArgs = append(args.ExtraArgs, "--"+p.Name, strValue)
		}
	}

	// 按顺序排序位置参数并添加到结果
	if len(positionalArgs) > 0 {
		// 简单冒泡排序（位置参数通常很少）
		for i := 0; i < len(positionalArgs)-1; i++ {
			for j := i + 1; j < len(positionalArgs); j++ {
				if positionalArgs[i].order > positionalArgs[j].order {
					positionalArgs[i], positionalArgs[j] = positionalArgs[j], positionalArgs[i]
				}
			}
		}
		for _, pa := range positionalArgs {
			args.PositionalArgs = append(args.PositionalArgs, pa.value)
		}
	}

	return args, nil
}

// paramValueToString 将参数值转换为字符串
func paramValueToString(typ ParamType, value interface{}) (string, error) {
	switch typ {
	case ParamTypeString:
		return toString(value), nil

	case ParamTypeNumber:
		n, ok := toFloat64(value)
		if !ok {
			return "", fmt.Errorf("cannot convert %v to number", value)
		}
		// 如果是整数，去掉小数点
		if n == float64(int64(n)) {
			return fmt.Sprintf("%d", int64(n)), nil
		}
		return fmt.Sprintf("%g", n), nil

	case ParamTypeBoolean:
		b, ok := toBool(value)
		if !ok {
			return "", fmt.Errorf("cannot convert %v to boolean", value)
		}
		if b {
			return "true", nil
		}
		return "false", nil

	case ParamTypeOptions:
		return toString(value), nil

	case ParamTypeMultiOptions:
		items, ok := toStringSlice(value)
		if !ok {
			return "", fmt.Errorf("cannot convert %v to string slice", value)
		}
		return strings.Join(items, ","), nil

	case ParamTypeFile:
		// file 参数只返回文件名（路径隐藏在 Runner 内部）
		// Runner 会将文件下载到 INPUT_DIR，服务只需读取文件名
		switch v := value.(type) {
		case *BinaryData:
			// BinaryData: 只返回文件名，不暴露路径
			return v.FileName, nil
		case string:
			// 如果是路径字符串，提取文件名
			if strings.Contains(v, "/") || strings.Contains(v, "\\") {
				return filepath.Base(v), nil
			}
			return v, nil
		case []interface{}:
			parts := make([]string, 0, len(v))
			for _, item := range v {
				val := toString(item)
				// 提取文件名
				if strings.Contains(val, "/") || strings.Contains(val, "\\") {
					val = filepath.Base(val)
				}
				parts = append(parts, val)
			}
			return strings.Join(parts, " "), nil
		case []string:
			parts := make([]string, 0, len(v))
			for _, val := range v {
				// 提取文件名
				if strings.Contains(val, "/") || strings.Contains(val, "\\") {
					val = filepath.Base(val)
				}
				parts = append(parts, val)
			}
			return strings.Join(parts, " "), nil
		default:
			return toString(value), nil
		}

	case ParamTypeJSON:
		// JSON 值：如果已经是字符串直接返回，否则 marshal
		if str, ok := value.(string); ok {
			return str, nil
		}
		data, err := json.Marshal(value)
		if err != nil {
			return "", fmt.Errorf("cannot marshal JSON: %w", err)
		}
		return string(data), nil

	case ParamTypeCollection:
		// collection 整体序列化为 JSON
		data, err := json.Marshal(value)
		if err != nil {
			return "", fmt.Errorf("cannot marshal collection: %w", err)
		}
		return string(data), nil

	default:
		return toString(value), nil
	}
}

// flattenCollectionArgs 将 collection 子参数展开为 --child_name value 的参数列表
func flattenCollectionArgs(children []NodeParam, valueMap map[string]interface{}) ([]string, error) {
	var args []string
	for _, child := range children {
		if !EvaluateDisplayRules(&child, valueMap) {
			continue
		}
		value := child.Value
		if value == nil {
			value = child.Default
		}
		if value == nil {
			continue
		}
		strValue, err := paramValueToString(child.Type, value)
		if err != nil {
			return nil, fmt.Errorf("child %q: %w", child.Name, err)
		}
		args = append(args, "--"+child.Name, strValue)
	}
	return args, nil
}
