package database

import (
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"strings"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/minio/minio-go/v7/pkg/encrypt"
)

type S3Def struct {
	Buckets []S3Bucket
}

func (d S3Def) DatabaseType() DatabaseType {
	return DatabaseTypeS3
}

func (d S3Def) dbDefinition() {}

type S3[C any] interface {
	Database[S3Connection, S3Def, C]
	Definition() S3Def
}

type S3Bucket struct {
	Name    string
	Options minio.MakeBucketOptions
}

type S3ConnectionConfig struct {
	Endpoint        string
	AccessKeyID     string
	SecretAccessKey string
	Secure          bool
	SSECKey         string
}

type S3Connection struct {
	client     *minio.Client
	encryption encrypt.ServerSide
}

func NewS3Client(cfg S3ConnectionConfig) (S3Connection, error) {
	client, err := minio.New(cfg.Endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(cfg.AccessKeyID, cfg.SecretAccessKey, ""),
		Secure: cfg.Secure,
	})
	if err != nil {
		return S3Connection{}, fmt.Errorf("failed to create minio client: %w", err)
	}

	var encryption encrypt.ServerSide
	if cfg.SSECKey != "" {
		key, err := hex.DecodeString(cfg.SSECKey)
		if err != nil {
			return S3Connection{}, fmt.Errorf("failed to decode S3 encryption key: %w", err)
		}

		encryption, err = encrypt.NewSSEC(key)
		if err != nil {
			return S3Connection{}, fmt.Errorf("failed to create S3 encryption: %w", err)
		}
	}

	if encryption == nil {
		slog.Warn("No S3 SSEC key provided, data will not be encrypted at rest")
	}

	return S3Connection{
		client:     client,
		encryption: encryption,
	}, nil
}

func (c S3Connection) Connection() S3Connection {
	return c
}

func (c S3Connection) DatabaseType() DatabaseType {
	return DatabaseTypeS3
}

func (c S3Connection) dbConnection() any {
	return c.client
}

// PutObject uploads an object to S3.
// It's a small wrapper around the minio.Client.PutObject method that adds SSEC encryption if a key is configured.
func (c *S3Connection) PutObject(
	ctx context.Context,
	bucketName string,
	objectName string,
	reader io.Reader,
	objectSize int64,
	opts minio.PutObjectOptions,
) (info minio.UploadInfo, err error) {
	if c.encryption != nil && opts.ServerSideEncryption == nil {
		opts.ServerSideEncryption = c.encryption
	}

	return c.client.PutObject(ctx, bucketName, objectName, reader, objectSize, opts)
}

// GetObject downloads an object from S3.
// It's a small wrapper around the minio.Client.GetObject method that adds SSEC encryption if a key is configured.
func (c *S3Connection) GetObject(
	ctx context.Context,
	bucketName string,
	objectName string,
	opts minio.GetObjectOptions,
) (io.Reader, error) {
	if c.encryption != nil && opts.ServerSideEncryption == nil {
		opts.ServerSideEncryption = c.encryption
	}

	return c.client.GetObject(ctx, bucketName, objectName, opts)
}

// RemoveObject deletes an object from S3.
// It's a small wrapper around the minio.Client.RemoveObject method.
func (c *S3Connection) RemoveObject(
	ctx context.Context,
	bucketName string,
	objectName string,
	opts minio.RemoveObjectOptions,
) error {
	return c.client.RemoveObject(ctx, bucketName, objectName, opts)
}

// StatObject retrieves object metadata from S3.
// It's a small wrapper around the minio.Client.StatObject method that adds SSEC encryption if a key is configured.
func (c *S3Connection) StatObject(
	ctx context.Context,
	bucketName string,
	objectName string,
	opts minio.StatObjectOptions,
) (minio.ObjectInfo, error) {
	if c.encryption != nil && opts.ServerSideEncryption == nil {
		opts.ServerSideEncryption = c.encryption
	}

	return c.client.StatObject(ctx, bucketName, objectName, opts)
}

// CreateBucketIfNotExists creates a bucket if it doesn't exist.
// It's a small wrapper around the minio.Client.MakeBucket method.
func (c *S3Connection) CreateBucketIfNotExists(
	ctx context.Context,
	bucketName string,
	opts minio.MakeBucketOptions,
) error {
	exists, err := c.client.BucketExists(ctx, bucketName)
	if err != nil {
		return fmt.Errorf("failed to check if bucket %s exists: %w", bucketName, err)
	}

	if !exists {
		err = c.client.MakeBucket(ctx, bucketName, opts)
		if err != nil {
			return fmt.Errorf("failed to create bucket %s: %w", bucketName, err)
		}
	}

	return nil
}

func (c *S3Connection) PresignedDownloadURL(ctx context.Context, bucketName string, objectName string, expires time.Duration, reqParams url.Values) (string, error) {
	res, err := c.client.PresignedGetObject(ctx, bucketName, objectName, expires, reqParams)
	if err != nil {
		return "", fmt.Errorf("failed to get presigned download URL: %w", err)
	}
	return res.String(), nil
}

func IsS3NotFoundError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "The specified key does not exist.")
}

func (c *S3Connection) Migrate(ctx context.Context, db S3Def) error {
	for _, bucket := range db.Buckets {
		err := c.CreateBucketIfNotExists(ctx, bucket.Name, bucket.Options)
		if err != nil {
			return fmt.Errorf("failed to create bucket %s: %w", bucket.Name, err)
		}
	}

	return nil
}
