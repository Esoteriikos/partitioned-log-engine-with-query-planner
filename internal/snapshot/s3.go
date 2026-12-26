package snapshot

import (
	"context"
	"io"
	"strings"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

// S3 stores snapshots in a bucket of any S3-compatible service.
type S3 struct {
	c      *minio.Client
	bucket string
}

// S3Options says where the bucket is.
type S3Options struct {
	Endpoint  string // http://host:port or https://host
	Bucket    string
	AccessKey string
	SecretKey string
	Region    string
}

// NewS3 connects and creates the bucket if it does not exist.
func NewS3(ctx context.Context, o S3Options) (*S3, error) {
	host, secure := strings.TrimPrefix(o.Endpoint, "https://"), strings.HasPrefix(o.Endpoint, "https://")
	host = strings.TrimSuffix(strings.TrimPrefix(host, "http://"), "/")
	c, err := minio.New(host, &minio.Options{Creds: credentials.NewStaticV4(o.AccessKey, o.SecretKey, ""), Secure: secure, Region: o.Region})
	if err != nil {
		return nil, err
	}
	ok, err := c.BucketExists(ctx, o.Bucket)
	if err != nil {
		return nil, err
	}
	if !ok {
		if err := c.MakeBucket(ctx, o.Bucket, minio.MakeBucketOptions{Region: o.Region}); err != nil {
			return nil, err
		}
	}
	return &S3{c: c, bucket: o.Bucket}, nil
}

// Put uploads one object.
func (s *S3) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	_, err := s.c.PutObject(ctx, s.bucket, key, r, size, minio.PutObjectOptions{ContentType: "application/octet-stream"})
	return err
}

// Get opens one object.
func (s *S3) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	return s.c.GetObject(ctx, s.bucket, key, minio.GetObjectOptions{})
}

// List returns every key under prefix.
func (s *S3) List(ctx context.Context, prefix string) ([]string, error) {
	var keys []string
	for o := range s.c.ListObjects(ctx, s.bucket, minio.ListObjectsOptions{Prefix: prefix, Recursive: true}) {
		if o.Err != nil {
			return nil, o.Err
		}
		keys = append(keys, o.Key)
	}
	return keys, nil
}
