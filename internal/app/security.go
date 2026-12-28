package app

import (
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"os"
	"strings"

	"github.com/gin-gonic/gin"
)

type clusterTLS struct {
	server *tls.Config
	client *tls.Config
}

func loadClusterTLS() (clusterTLS, error) {
	certFile := os.Getenv("KVGO_TLS_CERT")
	keyFile := os.Getenv("KVGO_TLS_KEY")
	caFile := os.Getenv("KVGO_TLS_CA")
	if certFile == "" && keyFile == "" && caFile == "" {
		return clusterTLS{}, nil
	}
	if certFile == "" || keyFile == "" || caFile == "" {
		return clusterTLS{}, fmt.Errorf("KVGO_TLS_CERT, KVGO_TLS_KEY, and KVGO_TLS_CA must be set together")
	}

	certificate, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return clusterTLS{}, fmt.Errorf("load TLS key pair: %w", err)
	}
	caPEM, err := os.ReadFile(caFile)
	if err != nil {
		return clusterTLS{}, fmt.Errorf("read TLS CA: %w", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		return clusterTLS{}, fmt.Errorf("KVGO_TLS_CA contains no certificates")
	}

	return clusterTLS{
		server: &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{certificate},
			ClientCAs:    roots,
			ClientAuth:   tls.RequireAndVerifyClientCert,
		},
		client: &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{certificate},
			RootCAs:      roots,
		},
	}, nil
}

func validateExposure(host string, tlsEnabled bool) error {
	if isLoopbackHost(host) || os.Getenv("KVGO_ALLOW_INSECURE_NETWORK") == "1" {
		return nil
	}
	if !tlsEnabled {
		return fmt.Errorf("refusing to bind plaintext services to non-loopback host %q", host)
	}
	if os.Getenv("KVGO_API_TOKEN") == "" {
		return fmt.Errorf("KVGO_API_TOKEN is required for non-loopback HTTP service")
	}
	return nil
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func bearerAuth(token string) gin.HandlerFunc {
	return func(ctx *gin.Context) {
		provided := strings.TrimPrefix(ctx.GetHeader("Authorization"), "Bearer ")
		if len(provided) != len(token) || subtle.ConstantTimeCompare([]byte(provided), []byte(token)) != 1 {
			ctx.AbortWithStatusJSON(401, gin.H{"error": "unauthorized"})
			return
		}
		ctx.Next()
	}
}
