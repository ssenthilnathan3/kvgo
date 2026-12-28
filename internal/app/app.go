package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/ssenthilnathan3/kvgo/internal/api"
	"github.com/ssenthilnathan3/kvgo/internal/cluster"
	"github.com/ssenthilnathan3/kvgo/internal/persistence"
	"github.com/ssenthilnathan3/kvgo/internal/store"
	pb "github.com/ssenthilnathan3/kvgo/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

type Seed struct {
	ID   string `json:"id"`
	Host string `json:"host"`
	Port int    `json:"port"`
	Grpc int    `json:"grpc"`
}

type SeedFile struct {
	Seeds []Seed `json:"seeds"`
}

func NewCluster(nodeID string) (*cluster.Cluster, error) {
	seedPath := os.Getenv("KVGO_SEEDS_FILE")
	if seedPath == "" {
		seedPath = "seeds.json"
	}
	file, err := os.Open(seedPath)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", seedPath, err)
	}
	defer file.Close()

	var config SeedFile
	if err := json.NewDecoder(file).Decode(&config); err != nil {
		return nil, fmt.Errorf("parse %s: %w", seedPath, err)
	}

	var self *Seed
	peers := make([]cluster.Node, 0, len(config.Seeds)-1)
	for i := range config.Seeds {
		seed := config.Seeds[i]
		if seed.ID == nodeID {
			self = &seed
			continue
		}
		peers = append(peers, cluster.Node{ID: seed.ID, Host: seed.Host, Port: seed.Port, Grpc: seed.Grpc})
	}
	if self == nil {
		return nil, fmt.Errorf("node ID %q not found in %s", nodeID, seedPath)
	}
	if self.Host == "" || self.Port <= 0 || self.Grpc <= 0 {
		return nil, fmt.Errorf("invalid address configuration for node %q", nodeID)
	}

	configTLS, err := loadClusterTLS()
	if err != nil {
		return nil, err
	}
	if err := validateExposure(self.Host, configTLS.server != nil); err != nil {
		return nil, err
	}

	result := &cluster.Cluster{
		Self:      cluster.Node{ID: self.ID, Host: self.Host, Port: self.Port, Grpc: self.Grpc},
		Peers:     peers,
		ClientTLS: configTLS.client,
	}
	result.Self.Alive.Store(true)
	return result, nil
}

func NewServer(clusterConfig *cluster.Cluster, stopChan <-chan struct{}) (*gin.Engine, *grpc.Server, *store.Store, error) {
	dataDir := os.Getenv("KVGO_DATA_DIR")
	if dataDir == "" {
		dataDir = "."
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, nil, nil, fmt.Errorf("create data directory: %w", err)
	}

	walMaxChan := make(chan struct{}, 1)
	persister := &persistence.JSONFilePersister{Path: filepath.Join(dataDir, persistence.DB)}
	loader := &persistence.WALLoader{
		WALPath: filepath.Join(dataDir, persistence.WALPath),
		WALMax:  persistence.WALMax,
		WALChan: walMaxChan,
	}

	snapshot, err := persister.Load()
	if err != nil {
		return nil, nil, nil, err
	}
	wal, err := loader.LoadWAL()
	if err != nil {
		return nil, nil, nil, err
	}
	s := &store.Store{
		Data: snapshot.Data, CurrentTerm: snapshot.CurrentTerm, Index: snapshot.Index,
		Persister: persister, WAL: loader,
	}
	if err := s.Exec(wal); err != nil {
		return nil, nil, nil, err
	}

	raftNode, err := cluster.NewRaftNodeWithStorage(
		clusterConfig.Self.ID,
		clusterConfig,
		func(entry *pb.LogEntry) error {
			return s.Apply(entry.Term, entry.Index, entry.Command, entry.Key, entry.Value)
		},
		&cluster.FileRaftStorage{Path: filepath.Join(dataDir, "raft-state.json")},
	)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("load raft state: %w", err)
	}
	clusterConfig.Raft = raftNode

	h := api.Handler{
		Store: s,
		Propose: func(ctx context.Context, command, key, value string) error {
			proposalCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			return clusterConfig.Raft.Propose(proposalCtx, command, key, value)
		},
	}

	if loader.WALIndex >= persistence.WALMax {
		walMaxChan <- struct{}{}
	}
	go func() {
		for {
			select {
			case <-walMaxChan:
				if err := s.Checkpoint(); err != nil {
					log.Printf("checkpoint error: %v", err)
				}
			case <-stopChan:
				return
			}
		}
	}()

	r := gin.Default()
	if token := os.Getenv("KVGO_API_TOKEN"); token != "" {
		r.Use(bearerAuth(token))
	}
	r.POST("/keys", h.CreateKey)
	r.GET("/keys/:key", h.GetKey)
	r.DELETE("/keys/:key", h.DeleteKey)

	configTLS, err := loadClusterTLS()
	if err != nil {
		return nil, nil, nil, err
	}
	grpcOptions := make([]grpc.ServerOption, 0, 1)
	if configTLS.server != nil {
		grpcOptions = append(grpcOptions, grpc.Creds(credentials.NewTLS(configTLS.server)))
	}
	grpcServer := grpc.NewServer(grpcOptions...)
	pb.RegisterCommsServiceServer(grpcServer, &cluster.CommsServer{Config: clusterConfig})
	pb.RegisterRaftServiceServer(grpcServer, &cluster.RaftServer{Node: raftNode})
	return r, grpcServer, s, nil
}

func RunServer(clusterConfig *cluster.Cluster) error {
	stopChan := make(chan struct{})
	r, grpcServer, _, err := NewServer(clusterConfig, stopChan)
	if err != nil {
		return fmt.Errorf("create server: %w", err)
	}

	grpcAddr := net.JoinHostPort(clusterConfig.Self.Host, strconv.Itoa(clusterConfig.Self.Grpc))
	grpcListener, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		return fmt.Errorf("listen for gRPC on %s: %w", grpcAddr, err)
	}
	defer grpcListener.Close()

	httpAddr := net.JoinHostPort(clusterConfig.Self.Host, strconv.Itoa(clusterConfig.Self.Port))
	httpListener, err := net.Listen("tcp", httpAddr)
	if err != nil {
		return fmt.Errorf("listen for HTTP on %s: %w", httpAddr, err)
	}
	defer httpListener.Close()

	runtimeCtx, cancelRuntime := context.WithCancel(context.Background())
	defer cancelRuntime()
	clusterConfig.ConnectAll()
	defer clusterConfig.Close()
	clusterConfig.Raft.Start(runtimeCtx)
	startHealthChecks(runtimeCtx, clusterConfig)

	serverErrors := make(chan error, 2)
	go func() {
		if err := grpcServer.Serve(grpcListener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			serverErrors <- fmt.Errorf("gRPC server: %w", err)
		}
	}()

	httpServer := &http.Server{
		Addr:              httpAddr,
		Handler:           r,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	go func() {
		var serveErr error
		if os.Getenv("KVGO_TLS_CERT") != "" {
			serveErr = httpServer.ServeTLS(httpListener, os.Getenv("KVGO_TLS_CERT"), os.Getenv("KVGO_TLS_KEY"))
		} else {
			serveErr = httpServer.Serve(httpListener)
		}
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			serverErrors <- fmt.Errorf("HTTP server: %w", serveErr)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(quit)
	select {
	case sig := <-quit:
		log.Printf("Shutting down after %s", sig)
	case err := <-serverErrors:
		cancelRuntime()
		close(stopChan)
		grpcServer.Stop()
		return err
	}

	cancelRuntime()
	close(stopChan)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		log.Printf("HTTP shutdown error: %v", err)
	}
	grpcServer.GracefulStop()
	return nil
}

func startHealthChecks(ctx context.Context, config *cluster.Cluster) {
	for i := range config.Peers {
		peer := &config.Peers[i]
		client, exists := config.Clients[peer.ID]
		if !exists {
			continue
		}
		go func(c *cluster.PeerClient, p *cluster.Node) {
			ticker := time.NewTicker(5 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					pingCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
					err := c.Ping(pingCtx)
					cancel()
					p.Alive.Store(err == nil)
				}
			}
		}(client, peer)
	}
}
