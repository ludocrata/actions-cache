package s3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/ludocrata/actions-cache/internal/backend"
)

// Config configures the AWS S3 / S3-compatible (MinIO, R2, etc.) cache backend.
type Config struct {
	Bucket          string
	Prefix          string
	Region          string
	Endpoint        string // Optional custom S3-compatible endpoint URL
	ForcePathStyle  bool
	AccessKeyID     string // Optional inline credentials fallback (ambient IAM/OIDC used first)
	SecretAccessKey string
	SessionToken    string
	PartSizeBytes   int64 // Optional multipart chunk size
	Concurrency     int   // Optional parallel upload concurrency
}

// Store implements backend.Store backed by S3 or an S3-compatible service.
type Store struct {
	client   *awss3.Client
	transfer *transfermanager.Client
	bucket   string
	prefix   string
}

// New constructs an S3 Store using the official AWS SDK for Go v2.
func New(ctx context.Context, cfg Config) (*Store, error) {
	if strings.TrimSpace(cfg.Bucket) == "" {
		return nil, errors.New("s3 backend requires a non-empty bucket")
	}

	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.ForceAttemptHTTP2 = true
	tr.MaxIdleConns = 64
	tr.MaxIdleConnsPerHost = 16
	httpClient := &http.Client{
		Transport: tr,
		Timeout:   15 * time.Minute,
	}

	var loadOpts []func(*awsconfig.LoadOptions) error
	loadOpts = append(loadOpts, awsconfig.WithHTTPClient(httpClient))

	region := strings.TrimSpace(cfg.Region)
	if region == "" && cfg.Endpoint != "" {
		// S3-compatible services like MinIO/R2 still require a non-empty signing region.
		region = "us-east-1"
	}
	if region != "" {
		loadOpts = append(loadOpts, awsconfig.WithRegion(region))
	}

	if cfg.AccessKeyID != "" && cfg.SecretAccessKey != "" {
		loadOpts = append(loadOpts, awsconfig.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(cfg.AccessKeyID, cfg.SecretAccessKey, cfg.SessionToken),
		))
	}

	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, loadOpts...)
	if err != nil {
		return nil, fmt.Errorf("load AWS config: %w", err)
	}

	client := awss3.NewFromConfig(awsCfg, func(o *awss3.Options) {
		if cfg.Endpoint != "" {
			o.BaseEndpoint = aws.String(cfg.Endpoint)
		}
		if cfg.ForcePathStyle {
			o.UsePathStyle = true
		}
	})

	tm := transfermanager.New(client, func(o *transfermanager.Options) {
		if cfg.PartSizeBytes > 0 {
			o.PartSizeBytes = cfg.PartSizeBytes
		}
		if cfg.Concurrency > 0 {
			o.Concurrency = cfg.Concurrency
		}
	})

	return &Store{
		client:   client,
		transfer: tm,
		bucket:   strings.TrimSpace(cfg.Bucket),
		prefix:   backend.CleanPrefix(cfg.Prefix),
	}, nil
}

func (s *Store) Name() string { return "s3" }

func (s *Store) Close() error { return nil }

func isNotFoundErr(err error) bool {
	if err == nil {
		return false
	}
	var notFound *types.NotFound
	var noSuchKey *types.NoSuchKey
	if errors.As(err, &notFound) || errors.As(err, &noSuchKey) {
		return true
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		code := apiErr.ErrorCode()
		return code == "NotFound" || code == "NoSuchKey" || code == "404"
	}
	return false
}

func (s *Store) Exists(ctx context.Context, key string) (bool, error) {
	objKey := backend.ObjectName(s.prefix, key)
	_, err := s.client.HeadObject(ctx, &awss3.HeadObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(objKey),
	})
	if err != nil {
		if isNotFoundErr(err) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (s *Store) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	objKey := backend.ObjectName(s.prefix, key)
	out, err := s.client.GetObject(ctx, &awss3.GetObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(objKey),
	})
	if err != nil {
		if isNotFoundErr(err) {
			return nil, backend.ErrNotFound
		}
		return nil, err
	}
	return out.Body, nil
}

func (s *Store) Put(ctx context.Context, key string, r io.Reader, _ int64) error {
	objKey := backend.ObjectName(s.prefix, key)
	_, err := s.transfer.UploadObject(ctx, &transfermanager.UploadObjectInput{
		Bucket:      aws.String(s.bucket),
		Key:         aws.String(objKey),
		Body:        r,
		ContentType: aws.String("application/octet-stream"),
	})
	if err != nil {
		return fmt.Errorf("upload s3://%s/%s: %w", s.bucket, objKey, err)
	}
	return nil
}

func (s *Store) ListPrefix(ctx context.Context, prefix string) ([]backend.ObjectInfo, error) {
	encodedPrefix := backend.EncodeKey(prefix)
	queryPrefix := encodedPrefix
	if s.prefix != "" {
		queryPrefix = s.prefix + "/" + encodedPrefix
	}

	paginator := awss3.NewListObjectsV2Paginator(s.client, &awss3.ListObjectsV2Input{
		Bucket: aws.String(s.bucket),
		Prefix: aws.String(queryPrefix),
	})

	var results []backend.ObjectInfo
	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		for _, obj := range page.Contents {
			if obj.Key == nil {
				continue
			}
			key, ok := backend.KeyFromObjectName(s.prefix, *obj.Key)
			if !ok || !strings.HasPrefix(key, prefix) {
				continue
			}
			var updated time.Time
			if obj.LastModified != nil {
				updated = *obj.LastModified
			}
			var size int64
			if obj.Size != nil {
				size = *obj.Size
			}
			results = append(results, backend.ObjectInfo{
				Key:       key,
				Size:      size,
				UpdatedAt: updated,
			})
		}
	}
	return results, nil
}
