package replicated

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/ngntu10/Go-S3-Engine/internal/blob"
	"github.com/ngntu10/Go-S3-Engine/internal/blob/grpcnode"
	"github.com/ngntu10/Go-S3-Engine/internal/blob/storagepb"
)

const (
	defaultChunkSize        = 64 * 1024
	defaultNodeChanBuf      = 8 // 8 * 64 KiB = 512 KiB max in-flight per node
	defaultChunkSendTimeout = 5 * time.Second
	defaultRPCTimeout       = 5 * time.Second
	defaultTailAckTimeout   = 5 * time.Second
	defaultCooldown         = 5 * time.Second
	defaultRepairQueueSize  = 4096
	defaultRepairMaxRetries = 5
	defaultRepairBaseDelay  = 200 * time.Millisecond
)

var (
	_ blob.Store       = (*Store)(nil)
	_ blob.RangeOpener = (*Store)(nil)
)

// Config configures the distributed ReplicatedBlobStore coordinator (N=3, W=2, R=1).
type Config struct {
	Addrs            []string
	WriteQuorum      int           // defaults to len(nodes)/2 + 1 (2 for N=3)
	ChunkSendTimeout time.Duration // timeout waiting on a slow node channel before dropping it (when >= W nodes remain)
	RPCTimeout       time.Duration // timeout for short control RPCs (Delete, CheckWatermark, DiskUsage, CleanupTmp)
	TailAckTimeout   time.Duration // grace period for remaining replica(s) to finish after W ACKs
	NodeCooldown     time.Duration // duration to deprioritize an unavailable node
	RepairQueueSize  int           // bounded capacity for Hinted Handoff + Read-Repair queue
	RepairMaxRetries int           // max retry attempts per repair job before dropping
	RepairBaseDelay  time.Duration // initial backoff between repair retries
	Logger           *slog.Logger
}

type replicaNode struct {
	addr          string
	client        storagepb.StorageNodeClient
	conn          *grpc.ClientConn
	cooldownUntil atomic.Int64 // UnixNano; > now means node recently failed transport
}

func (n *replicaNode) isHealthy(now time.Time) bool {
	return now.UnixNano() >= n.cooldownUntil.Load()
}

func (n *replicaNode) markUnhealthy(d time.Duration) {
	n.cooldownUntil.Store(time.Now().Add(d).UnixNano())
}

func (n *replicaNode) markHealthy() {
	n.cooldownUntil.Store(0)
}

// Store implements blob.Store and blob.RangeOpener over N gRPC storage nodes with
// Quorum writes (W=2), R=1 reads with fallback, distributed GC/walk, and async repair.
type Store struct {
	nodes            []*replicaNode
	writeQuorum      int
	chunkSendTimeout time.Duration
	rpcTimeout       time.Duration
	tailAckTimeout   time.Duration
	nodeCooldown     time.Duration
	logger           *slog.Logger

	rrCounter atomic.Uint64

	baseCtx    context.Context
	baseCancel context.CancelFunc
	bgWG       sync.WaitGroup

	repair *repairWorker
}

// New dials all configured storage node addresses and starts the async repair worker.
func New(cfg Config) (*Store, error) {
	if len(cfg.Addrs) == 0 {
		return nil, errors.New("replicated: at least one storage node address is required")
	}

	nodes := make([]*replicaNode, 0, len(cfg.Addrs))
	for _, addr := range cfg.Addrs {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			for _, n := range nodes {
				_ = n.conn.Close()
			}
			return nil, fmt.Errorf("replicated: dial %s: %w", addr, err)
		}
		nodes = append(nodes, &replicaNode{
			addr:   addr,
			client: storagepb.NewStorageNodeClient(conn),
			conn:   conn,
		})
	}
	return newStore(cfg, nodes)
}

// NewWithClients constructs a Store from pre-built gRPC clients (primarily for tests).
func NewWithClients(cfg Config, clients []storagepb.StorageNodeClient) (*Store, error) {
	if len(clients) == 0 {
		return nil, errors.New("replicated: at least one storage node client is required")
	}
	nodes := make([]*replicaNode, len(clients))
	for i, c := range clients {
		addr := fmt.Sprintf("node-%d", i)
		if i < len(cfg.Addrs) && cfg.Addrs[i] != "" {
			addr = cfg.Addrs[i]
		}
		nodes[i] = &replicaNode{addr: addr, client: c}
	}
	return newStore(cfg, nodes)
}

func newStore(cfg Config, nodes []*replicaNode) (*Store, error) {
	w := cfg.WriteQuorum
	if w <= 0 {
		w = len(nodes)/2 + 1
	}
	if w > len(nodes) {
		return nil, fmt.Errorf("replicated: write quorum %d exceeds node count %d", w, len(nodes))
	}

	chunkTimeout := cfg.ChunkSendTimeout
	if chunkTimeout <= 0 {
		chunkTimeout = defaultChunkSendTimeout
	}
	rpcTimeout := cfg.RPCTimeout
	if rpcTimeout <= 0 {
		rpcTimeout = defaultRPCTimeout
	}
	tailTimeout := cfg.TailAckTimeout
	if tailTimeout <= 0 {
		tailTimeout = defaultTailAckTimeout
	}
	cooldown := cfg.NodeCooldown
	if cooldown <= 0 {
		cooldown = defaultCooldown
	}
	repairQueue := cfg.RepairQueueSize
	if repairQueue <= 0 {
		repairQueue = defaultRepairQueueSize
	}
	repairMaxRetries := cfg.RepairMaxRetries
	if repairMaxRetries <= 0 {
		repairMaxRetries = defaultRepairMaxRetries
	}
	repairBaseDelay := cfg.RepairBaseDelay
	if repairBaseDelay <= 0 {
		repairBaseDelay = defaultRepairBaseDelay
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	baseCtx, baseCancel := context.WithCancel(context.Background())
	s := &Store{
		nodes:            nodes,
		writeQuorum:      w,
		chunkSendTimeout: chunkTimeout,
		rpcTimeout:       rpcTimeout,
		tailAckTimeout:   tailTimeout,
		nodeCooldown:     cooldown,
		logger:           logger,
		baseCtx:          baseCtx,
		baseCancel:       baseCancel,
	}
	s.repair = newRepairWorker(s, repairQueue, repairMaxRetries, repairBaseDelay)
	s.bgWG.Add(1)
	go func() {
		defer s.bgWG.Done()
		s.repair.run(baseCtx)
	}()

	return s, nil
}

// Close stops background repair/tail-ack goroutines and closes all gRPC client connections.
func (s *Store) Close() error {
	s.baseCancel()
	s.bgWG.Wait()

	var firstErr error
	for _, n := range s.nodes {
		if n.conn != nil {
			if err := n.conn.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

// Delete fans out DeleteBlob to all N nodes. Succeeds if at least W nodes delete (or report missing);
// any surviving replica on a temporarily dead node will be cleaned by Orphan Scanner after recovery.
func (s *Store) Delete(ctx context.Context, blobID string) error {
	if err := blob.ValidateBlobID(blobID); err != nil {
		return err
	}

	var (
		wg        sync.WaitGroup
		mu        sync.Mutex
		succeeded int
		lastErr   error
	)

	for i, n := range s.nodes {
		wg.Add(1)
		go func(idx int, node *replicaNode) {
			defer wg.Done()
			rpcCtx, cancel := context.WithTimeout(ctx, s.rpcTimeout)
			defer cancel()

			_, err := node.client.DeleteBlob(rpcCtx, &storagepb.DeleteBlobRequest{BlobId: blobID})
			if err != nil {
				if grpcnode.IsUnavailable(err) {
					node.markUnhealthy(s.nodeCooldown)
				}
				mu.Lock()
				lastErr = grpcnode.FromGRPCError(err)
				mu.Unlock()
				return
			}
			node.markHealthy()
			mu.Lock()
			succeeded++
			mu.Unlock()
		}(i, n)
	}
	wg.Wait()

	if succeeded >= s.writeQuorum {
		return nil
	}
	if lastErr != nil {
		return fmt.Errorf("%w: delete %s succeeded on %d/%d nodes: %v", blob.ErrUnavailable, blobID, succeeded, len(s.nodes), lastErr)
	}
	return fmt.Errorf("%w: delete %s succeeded on %d/%d nodes", blob.ErrUnavailable, blobID, succeeded, len(s.nodes))
}

// CheckWatermark verifies that at least W storage nodes have sufficient free space.
func (s *Store) CheckWatermark(ctx context.Context, incomingSize int64) error {
	var (
		wg          sync.WaitGroup
		mu          sync.Mutex
		passed      int
		outOfSpace  int
		unavailable int
	)

	for _, n := range s.nodes {
		wg.Add(1)
		go func(node *replicaNode) {
			defer wg.Done()
			rpcCtx, cancel := context.WithTimeout(ctx, s.rpcTimeout)
			defer cancel()

			_, err := node.client.CheckWatermark(rpcCtx, &storagepb.CheckWatermarkRequest{
				IncomingSize: incomingSize,
			})
			if err == nil {
				node.markHealthy()
				mu.Lock()
				passed++
				mu.Unlock()
				return
			}

			mapped := grpcnode.FromGRPCError(err)
			if grpcnode.IsUnavailable(err) {
				node.markUnhealthy(s.nodeCooldown)
			}
			mu.Lock()
			if errors.Is(mapped, blob.ErrInsufficientSpace) {
				outOfSpace++
			} else {
				unavailable++
			}
			mu.Unlock()
		}(n)
	}
	wg.Wait()

	if passed >= s.writeQuorum {
		return nil
	}
	if outOfSpace > 0 {
		return fmt.Errorf("%w: only %d/%d nodes pass watermark", blob.ErrInsufficientSpace, passed, len(s.nodes))
	}
	return fmt.Errorf("%w: only %d/%d nodes reachable for watermark check (%d unavailable)", blob.ErrUnavailable, passed, len(s.nodes), unavailable)
}

// DiskUsage aggregates capacity across reachable nodes, reporting the W-th largest FreeBytes
// (effective writable headroom for a W-replica write) and total TmpBytes across reachable nodes.
func (s *Store) DiskUsage(ctx context.Context) (blob.DiskStats, error) {
	type nodeDisk struct {
		total uint64
		free  uint64
		tmp   int64
	}

	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		results []nodeDisk
	)

	for _, n := range s.nodes {
		wg.Add(1)
		go func(node *replicaNode) {
			defer wg.Done()
			rpcCtx, cancel := context.WithTimeout(ctx, s.rpcTimeout)
			defer cancel()

			resp, err := node.client.DiskUsage(rpcCtx, &storagepb.DiskUsageRequest{})
			if err != nil {
				if grpcnode.IsUnavailable(err) {
					node.markUnhealthy(s.nodeCooldown)
				}
				return
			}
			node.markHealthy()
			mu.Lock()
			results = append(results, nodeDisk{
				total: resp.GetTotalBytes(),
				free:  resp.GetFreeBytes(),
				tmp:   resp.GetTmpBytes(),
			})
			mu.Unlock()
		}(n)
	}
	wg.Wait()

	if len(results) == 0 {
		return blob.DiskStats{}, fmt.Errorf("%w: no storage nodes reachable for disk usage", blob.ErrUnavailable)
	}

	// Sort descending by FreeBytes so index (W-1) reflects effective cluster write headroom.
	sort.Slice(results, func(i, j int) bool {
		return results[i].free > results[j].free
	})
	pickIdx := s.writeQuorum - 1
	if pickIdx >= len(results) {
		pickIdx = len(results) - 1
	}

	var totalTmp int64
	for _, r := range results {
		totalTmp += r.tmp
	}
	return blob.DiskStats{
		TotalBytes: results[pickIdx].total,
		FreeBytes:  results[pickIdx].free,
		TmpBytes:   totalTmp,
	}, nil
}

// CleanupTmp issues best-effort CleanupTmp calls to all reachable nodes on Gateway startup.
func (s *Store) CleanupTmp(ctx context.Context) (int, error) {
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		removed int
	)

	for _, n := range s.nodes {
		wg.Add(1)
		go func(node *replicaNode) {
			defer wg.Done()
			rpcCtx, cancel := context.WithTimeout(ctx, s.rpcTimeout)
			defer cancel()

			resp, err := node.client.CleanupTmp(rpcCtx, &storagepb.CleanupTmpRequest{})
			if err != nil {
				if grpcnode.IsUnavailable(err) {
					node.markUnhealthy(s.nodeCooldown)
				}
				s.logger.Warn("replicated cleanup tmp failed on node", "node", node.addr, "error", err)
				return
			}
			node.markHealthy()
			mu.Lock()
			removed += int(resp.GetRemovedFiles())
			mu.Unlock()
		}(n)
	}
	wg.Wait()
	return removed, nil
}

// WalkBlobs streams ListBlobs from every reachable node, deduplicates by blob_id keeping the
// newest ModTime (safest against deleting a recently repaired replica), and invokes fn once per blob.
func (s *Store) WalkBlobs(ctx context.Context, fn func(blob.BlobMeta) error) error {
	seen := make(map[string]blob.BlobMeta)
	reachable := 0

	for _, node := range s.nodes {
		if err := ctx.Err(); err != nil {
			return err
		}

		stream, err := node.client.ListBlobs(ctx, &storagepb.ListBlobsRequest{})
		if err != nil {
			if grpcnode.IsUnavailable(err) {
				node.markUnhealthy(s.nodeCooldown)
			}
			s.logger.Warn("replicated walk skipped unreachable node", "node", node.addr, "error", err)
			continue
		}

		nodeOK := true
		for {
			entry, recvErr := stream.Recv()
			if recvErr == io.EOF {
				break
			}
			if recvErr != nil {
				if grpcnode.IsUnavailable(recvErr) {
					node.markUnhealthy(s.nodeCooldown)
				}
				s.logger.Warn("replicated walk stream interrupted", "node", node.addr, "error", recvErr)
				nodeOK = false
				break
			}
			modTime := time.Unix(0, entry.GetModTimeUnixNano())
			id := entry.GetBlobId()
			if prev, exists := seen[id]; !exists || modTime.After(prev.ModTime) {
				seen[id] = blob.BlobMeta{
					BlobID:  id,
					Size:    entry.GetSize(),
					ModTime: modTime,
				}
			}
		}
		if nodeOK {
			node.markHealthy()
			reachable++
		}
	}

	if reachable == 0 {
		return fmt.Errorf("%w: no storage nodes reachable for walk", blob.ErrUnavailable)
	}

	for _, meta := range seen {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := fn(meta); err != nil {
			return err
		}
	}
	return nil
}

// orderedNodeIndices returns replica indices starting from the next round-robin slot,
// placing currently healthy nodes before nodes in cooldown.
func (s *Store) orderedNodeIndices() []int {
	n := len(s.nodes)
	start := int(s.rrCounter.Add(1)-1) % n
	now := time.Now()

	healthy := make([]int, 0, n)
	unhealthy := make([]int, 0, n)
	for offset := 0; offset < n; offset++ {
		idx := (start + offset) % n
		if s.nodes[idx].isHealthy(now) {
			healthy = append(healthy, idx)
		} else {
			unhealthy = append(unhealthy, idx)
		}
	}
	return append(healthy, unhealthy...)
}
