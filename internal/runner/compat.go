package runner

import (
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
)

// findPythonPath 查找可用的 Python 可执行文件路径。
// Windows 上优先用 python（避开 WindowsApps 下的 python3 stub）。
func findPythonPath() string {
	candidates := []string{"python3", "python"}
	if runtime.GOOS == "windows" {
		candidates = []string{"python", "python3"}
	}
	for _, cmd := range candidates {
		path, err := exec.LookPath(cmd)
		if err != nil {
			continue
		}
		// 规避 Windows Store stub：路径含 WindowsApps 的 python3.exe 是 stub
		if runtime.GOOS == "windows" {
			lower := strings.ToLower(filepath.ToSlash(path))
			if strings.Contains(lower, "windowsapps") && cmd == "python3" {
				continue
			}
		}
		return path
	}
	return ""
}
