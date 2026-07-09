// Package local 实现基于本地文件系统的 Storage 接口。
// 主要用于开发调试和单机部署场景。
//
// 使用:
//
//	import "github.com/shavyn195/go-flowpipe/contrib/storage-local"
//
//	store, err := local.New("/path/to/storage/root")
//	if err != nil { ... }
//	_ = store // 可传给 NodeExecutor 用于文件下载
package local

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// Storage 本地文件系统存储实现
type Storage struct {
	rootDir string
}

// New 创建本地存储。
// rootDir 为存储根目录，所有 bucket 都作为其下的子目录。
func New(rootDir string) (*Storage, error) {
	if err := os.MkdirAll(rootDir, 0o755); err != nil {
		return nil, fmt.Errorf("create root dir: %w", err)
	}
	return &Storage{rootDir: rootDir}, nil
}

// Upload 上传文件到指定 bucket/key
func (s *Storage) Upload(ctx context.Context, bucket, key string, reader io.Reader, size int64) error {
	dir := filepath.Join(s.rootDir, bucket)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create bucket dir: %w", err)
	}

	path := filepath.Join(dir, key)
	file, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("create file: %w", err)
	}
	defer file.Close()

	if _, err := io.Copy(file, reader); err != nil {
		return fmt.Errorf("write file: %w", err)
	}
	return nil
}

// Download 从指定 bucket/key 下载文件
func (s *Storage) Download(ctx context.Context, bucket, key string) (io.ReadCloser, error) {
	path := filepath.Join(s.rootDir, bucket, key)
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open file: %w", err)
	}
	return file, nil
}

// Delete 删除指定 bucket/key 的文件
func (s *Storage) Delete(ctx context.Context, bucket, key string) error {
	path := filepath.Join(s.rootDir, bucket, key)
	if err := os.Remove(path); err != nil {
		return fmt.Errorf("remove file: %w", err)
	}
	return nil
}

// Stat 获取文件信息
func (s *Storage) Stat(ctx context.Context, bucket, key string) (*Object, error) {
	path := filepath.Join(s.rootDir, bucket, key)
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("stat file: %w", err)
	}
	return &Object{
		Key:          key,
		Size:         info.Size(),
		LastModified: info.ModTime().Unix(),
		IsDir:        info.IsDir(),
	}, nil
}

// Object 本地存储对象元数据
type Object struct {
	Key          string
	Size         int64
	LastModified int64
	IsDir        bool
}
