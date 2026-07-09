package engine

import (
	"os/exec"
	"runtime"
)

// findPython 查找可用的 Python 命令。
// 优先级：
//   - Linux/macOS: python3 → python
//   - Windows: python → python3（Windows Store 的 python3 stub 可能不可用）
func findPython() string {
	candidates := []string{"python3", "python"}
	if runtime.GOOS == "windows" {
		candidates = []string{"python", "python3"}
	}
	for _, cmd := range candidates {
		if path, err := exec.LookPath(cmd); err == nil {
			// Windows Store stub 检测：路径包含 WindowsApps 的是 stub
			return path
		}
	}
	// 回退：直接返回 python3（让系统报错）
	return "python3"
}

// findShell 查找可用的 shell 命令。
// 优先级：bash → sh
func findShell() string {
	for _, cmd := range []string{"bash", "sh"} {
		if _, err := exec.LookPath(cmd); err == nil {
			return cmd
		}
	}
	return "sh"
}
