package temporal

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"time"

	"go.temporal.io/sdk/client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
)

const (
	TaskQueueCritical = "critical-payments"
	TaskQueueStandard = "standard-processing"
	TaskQueueBatch    = "batch-jobs"
)

type Config struct {
	HostPort  string
	Namespace string
	// Пути к сертификатам для mTLS. Если пустые — TLS без клиентского сертификата.
	CertPath string
	KeyPath  string
	// CAPath: пустая строка = системные CA (подходит для Temporal Cloud).
	CAPath string
}

func NewClient(cfg Config, opts ...client.Options) (client.Client, error) {
	options := client.Options{
		HostPort:  cfg.HostPort,
		Namespace: cfg.Namespace,
	}

	if cfg.CertPath != "" && cfg.KeyPath != "" {
		tlsCfg, err := buildTLSConfig(cfg)
		if err != nil {
			return nil, err
		}
		options.ConnectionOptions = client.ConnectionOptions{
			TLS: tlsCfg,
			DialOptions: []grpc.DialOption{
				grpc.WithKeepaliveParams(keepalive.ClientParameters{
					Time:                10 * time.Second,
					Timeout:             5 * time.Second,
					PermitWithoutStream: true,
				}),
			},
		}
	}

	return client.Dial(options)
}

func buildTLSConfig(cfg Config) (*tls.Config, error) {
	cert, err := tls.LoadX509KeyPair(cfg.CertPath, cfg.KeyPath)
	if err != nil {
		return nil, fmt.Errorf("load client cert: %w", err)
	}

	tlsCfg := &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	}

	if cfg.CAPath != "" {
		caPEM, err := os.ReadFile(cfg.CAPath)
		if err != nil {
			return nil, fmt.Errorf("read CA: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return nil, fmt.Errorf("invalid CA PEM")
		}
		tlsCfg.RootCAs = pool
	}

	return tlsCfg, nil
}

// ConfigFromEnv строит Config из стандартных переменных окружения.
func ConfigFromEnv() Config {
	hostPort := os.Getenv("TEMPORAL_HOST_PORT")
	if hostPort == "" {
		hostPort = "localhost:7233"
	}
	namespace := os.Getenv("TEMPORAL_NAMESPACE")
	if namespace == "" {
		namespace = "default"
	}
	return Config{
		HostPort:  hostPort,
		Namespace: namespace,
		CertPath:  os.Getenv("TEMPORAL_TLS_CERT"),
		KeyPath:   os.Getenv("TEMPORAL_TLS_KEY"),
		CAPath:    os.Getenv("TEMPORAL_TLS_CA"),
	}
}
