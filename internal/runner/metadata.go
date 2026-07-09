package runner

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

// ServiceMetadata 服务元数据（从 metadata.json 加载）
type ServiceMetadata struct {
	ServiceID       string   `json:"serviceId"`
	Type            string   `json:"type"`       // COMMAND / API
	Deployment      string   `json:"deployment"` // JAVA / GO / PYTHON
	Executable      string   `json:"executable"`
	Command         string   `json:"command,omitempty"`         // 结构化命令（程序名）
	Args            []string `json:"args,omitempty"`            // 结构化参数数组
	CommandTemplate string   `json:"commandTemplate,omitempty"` // 向后兼容：命令模板字符串
	APIURL          string   `json:"apiUrl,omitempty"`
	APIMethod       string   `json:"apiMethod,omitempty"`
}

// LoadServiceMetadata 加载服务 metadata.json
func LoadServiceMetadata(baseDir string, serviceID string) (*ServiceMetadata, error) {
	metadataPath := filepath.Join(baseDir, "services", serviceID, "metadata.json")
	data, err := os.ReadFile(metadataPath)
	if err != nil {
		return nil, fmt.Errorf("failed to read metadata.json for service %s: %w", serviceID, err)
	}

	var metadata ServiceMetadata
	if err := json.Unmarshal(data, &metadata); err != nil {
		return nil, fmt.Errorf("failed to parse metadata.json for service %s: %w", serviceID, err)
	}

	return &metadata, nil
}
