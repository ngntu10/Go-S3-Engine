package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"flag"
	"fmt"
	"io"
	"log"
	mathrand "math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
)

type listResult struct {
	IsTruncated           bool     `xml:"IsTruncated"`
	NextContinuationToken string   `xml:"NextContinuationToken"`
	Keys                  []string `xml:"Contents>Key"`
}

func main() {
	binPath := flag.String("bin", "./bin/s3server", "path to compiled s3server binary")
	endpoint := flag.String("endpoint", "http://127.0.0.1:9000", "S3 server endpoint")
	healthURL := flag.String("health", "http://127.0.0.1:9091/healthz", "healthz endpoint")
	bucket := flag.String("bucket", "crash-test", "target S3 bucket")
	kills := flag.Int("kills", 50, "number of random SIGKILL cycles (use 1000 for full durability gate)")
	writers := flag.Int("writers", 8, "concurrent writer goroutines")
	minInterval := flag.Duration("min-kill-interval", 80*time.Millisecond, "min time before kill -9")
	maxInterval := flag.Duration("max-kill-interval", 250*time.Millisecond, "max time before kill -9")
	accessKey := flag.String("access-key", "minioadmin", "S3 access key")
	secretKey := flag.String("secret-key", "minioadmin", "S3 secret key")
	region := flag.String("region", "us-east-1", "S3 region")
	flag.Parse()

	creds := aws.Credentials{AccessKeyID: *accessKey, SecretAccessKey: *secretKey}
	signer := v4.NewSigner(func(s *v4.SignerOptions) { s.DisableURIPathEscaping = true })
	client := &http.Client{Timeout: 5 * time.Second}

	startServer := func() *exec.Cmd {
		cmd := exec.Command(*binPath)
		cmd.Env = os.Environ()
		if err := cmd.Start(); err != nil {
			log.Fatalf("start s3server (%s): %v", *binPath, err)
		}
		if err := waitReady(client, *healthURL, 10*time.Second); err != nil {
			_ = cmd.Process.Kill()
			log.Fatalf("s3server did not become ready: %v", err)
		}
		return cmd
	}

	// Boot server and ensure target bucket exists.
	proc := startServer()
	defer func() {
		if proc != nil && proc.Process != nil {
			_ = proc.Process.Signal(syscall.SIGTERM)
			_, _ = proc.Process.Wait()
		}
	}()

	if status, err := signedRequest(client, signer, creds, *region, http.MethodPut, *endpoint+"/"+*bucket, nil); err != nil || (status != http.StatusOK && status != http.StatusConflict) {
		log.Fatalf("create bucket %s failed: status=%d err=%v", *bucket, status, err)
	}

	var (
		ackMu   sync.Mutex
		acked   = make(map[string]string) // key -> expected hex SHA-256 of last 200 OK
		seq     atomic.Int64
		stopWr  atomic.Bool
		wg      sync.WaitGroup
	)

	// Launch concurrent PutObject writers.
	for w := range *writers {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for !stopWr.Load() {
				n := seq.Add(1)
				key := fmt.Sprintf("w%d/obj-%06d.bin", workerID, n)
				size := 4096 + mathrand.IntN(64*1024)
				payload := make([]byte, size)
				_, _ = rand.Read(payload)
				sum := sha256.Sum256(payload)
				sumHex := hex.EncodeToString(sum[:])

				status, err := signedRequest(client, signer, creds, *region, http.MethodPut, *endpoint+"/"+*bucket+"/"+key, payload)
				if err == nil && status == http.StatusOK {
					ackMu.Lock()
					acked[key] = sumHex
					ackMu.Unlock()
				}
			}
		}(w)
	}

	// Execute N random SIGKILL -> restart cycles.
	for i := 1; i <= *kills; i++ {
		wait := *minInterval + time.Duration(mathrand.Int64N(int64(*maxInterval-*minInterval+1)))
		time.Sleep(wait)

		if err := proc.Process.Signal(syscall.SIGKILL); err != nil {
			log.Fatalf("kill -9 iteration %d failed: %v", i, err)
		}
		_, _ = proc.Process.Wait()

		proc = startServer()
		if i%10 == 0 || i == *kills {
			ackMu.Lock()
			ackCount := len(acked)
			ackMu.Unlock()
			log.Printf("crash cycle %d/%d complete (acknowledged 200 OK writes: %d)", i, *kills, ackCount)
		}
	}

	stopWr.Store(true)
	wg.Wait()

	// Final Audit 1: Every 200 OK write MUST exist and match its exact SHA-256.
	log.Printf("auditing %d acknowledged objects...", len(acked))
	for key, wantSHA := range acked {
		body, status, err := signedGet(client, signer, creds, *region, *endpoint+"/"+*bucket+"/"+key)
		if err != nil || status != http.StatusOK {
			log.Fatalf("DURABILITY VIOLATION: acked key %q unreadable (status=%d err=%v)", key, status, err)
		}
		got := sha256.Sum256(body)
		if hex.EncodeToString(got[:]) != wantSHA {
			log.Fatalf("CORRUPTION VIOLATION: acked key %q SHA-256 mismatch", key)
		}
	}

	// Final Audit 2: Every key returned by ListObjectsV2 MUST be readable (zero dangling metadata).
	listedCount := 0
	token := ""
	for {
		u := *endpoint + "/" + *bucket + "?list-type=2"
		if token != "" {
			u += "&continuation-token=" + token
		}
		body, status, err := signedGet(client, signer, creds, *region, u)
		if err != nil || status != http.StatusOK {
			log.Fatalf("ListObjectsV2 audit failed: status=%d err=%v", status, err)
		}
		var lr listResult
		if err := xml.Unmarshal(body, &lr); err != nil {
			log.Fatalf("decode ListObjectsV2 XML: %v", err)
		}
		for _, key := range lr.Keys {
			if _, ok := acked[key]; ok {
				listedCount++
				continue
			}
			// Key committed right before kill -9 (before 200 OK reached client): must still be readable!
			if _, st, err := signedGet(client, signer, creds, *region, *endpoint+"/"+*bucket+"/"+key); err != nil || st != http.StatusOK {
				log.Fatalf("DANGLING METADATA VIOLATION: listed key %q failed GET (status=%d err=%v)", key, st, err)
			}
			listedCount++
		}
		if !lr.IsTruncated {
			break
		}
		token = lr.NextContinuationToken
	}

	log.Printf("PASS: %d kills, %d acked objects verified, %d listed objects verified — ZERO data loss, ZERO dangling metadata!", *kills, len(acked), listedCount)
}

func waitReady(client *http.Client, healthURL string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := client.Get(healthURL)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	return fmt.Errorf("timeout waiting for %s", healthURL)
}

func signedRequest(client *http.Client, signer *v4.Signer, creds aws.Credentials, region, method, rawURL string, body []byte) (int, error) {
	sum := sha256.Sum256(body)
	payloadHash := hex.EncodeToString(sum[:])

	var rdr io.Reader
	if body != nil {
		rdr = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(context.Background(), method, rawURL, rdr)
	if err != nil {
		return 0, err
	}
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)
	if err := signer.SignHTTP(context.Background(), creds, req, payloadHash, "s3", region, time.Now().UTC()); err != nil {
		return 0, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, nil
}

func signedGet(client *http.Client, signer *v4.Signer, creds aws.Credentials, region, rawURL string) ([]byte, int, error) {
	sum := sha256.Sum256(nil)
	payloadHash := hex.EncodeToString(sum[:])

	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)
	if err := signer.SignHTTP(context.Background(), creds, req, payloadHash, "s3", region, time.Now().UTC()); err != nil {
		return nil, 0, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	return data, resp.StatusCode, err
}
