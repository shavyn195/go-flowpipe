// Package storage 定义对象存储接口抽象。
// 具体实现（本地文件系统、S3、OSS 等）由用户自行实现并通过依赖注入传入引擎。
package storage

import (
	"context"
	"io"
)

// Object 存储对象元数据
type Object struct {
	Key          string
	Size         int64
	ContentType  string
	LastModified int64
}

// Storage 存储接口抽象。
// 引擎通过此接口下载 file 类型参数引用的远程文件。
// 实现方可以是本地文件系统、AWS S3、阿里云 OSS 等。
type Storage interface {
	// Upload 上传文件
	Upload(ctx context.Context, bucket, key string, reader io.Reader, size int64) error

	// Download 下载文件
	Download(ctx context.Context, bucket, key string) (io.ReadCloser, error)

	// Delete 删除文件
	Delete(ctx context.Context, bucket, key string) error

	// Stat 获取文件信息
	Stat(ctx context.Context, bucket, key string) (*Object, error)
}

// HealthChecker 可选的健康检查接口
type HealthChecker interface {
	HealthCheck(ctx context.Context) error
}
