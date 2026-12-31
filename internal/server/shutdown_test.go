package server

import (
	"bytes"
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/sarna/worb/internal/auth"
	"github.com/sarna/worb/internal/filestream"
	"github.com/sarna/worb/internal/kafka"
	"github.com/sarna/worb/internal/store"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func TestHTTPListenFailure(t *testing.T) {
	var logs bytes.Buffer
	defer log.SetOutput(log.Writer())
	log.SetOutput(&logs)
	err := serveUntilStopped(t.Context(), &http.Server{Addr: "127.0.0.1:-1"}, time.Second)
	if err == nil || !strings.Contains(logs.String(), "startup failed: listen") {
		t.Fatalf("listen failure: err=%v logs=%s", err, logs.String())
	}
}

func TestHTTPShutdownTimeout(t *testing.T) {
	var logs bytes.Buffer
	defer log.SetOutput(log.Writer())
	log.SetOutput(&logs)
	ctx, stop := context.WithTimeout(t.Context(), 3*time.Second)
	defer stop()
	addr := make(chan string, 1)
	srv := &http.Server{
		Addr: "127.0.0.1:0",
		BaseContext: func(l net.Listener) context.Context {
			addr <- l.Addr().String()
			return t.Context()
		},
		Handler: http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			stop()
			<-r.Context().Done()
		}),
	}
	defer srv.Close()
	done := make(chan error, 1)
	go func() { done <- serveUntilStopped(ctx, srv, 10*time.Millisecond) }()
	select {
	case host := <-addr:
		client := &http.Client{Transport: &http.Transport{}, Timeout: 3 * time.Second}
		if resp, err := client.Get("http://" + host); err == nil {
			resp.Body.Close()
			t.Fatal("expected the active request to be interrupted")
		}
	case err := <-done:
		t.Fatalf("server stopped before accepting a request: %v", err)
	}
	err := <-done
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "HTTP shutdown") ||
		strings.Contains(logs.String(), "startup failed") {
		t.Fatalf("shutdown failure: err=%v logs=%s", err, logs.String())
	}
}

func TestKafkaDrainRepeatedSignal(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires Unix signals")
	}
	if os.Getenv("WORB_DRAIN_TEST_CHILD") != "1" {
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestKafkaDrainRepeatedSignal$")
		cmd.Env = append(os.Environ(), "WORB_DRAIN_TEST_CHILD=1")
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("shutdown interrupted: %v\n%s", err, output)
		}
		return
	}

	const topic = "shutdown-test"
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topic))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	t.Setenv("APP_ENV", "test")
	t.Setenv("WORB_KAFKA_ENABLED", "true")
	t.Setenv("KAFKA_BROKERS", cluster.ListenAddrs()[0])
	t.Setenv("CLUSTER_REGION", "test")
	t.Setenv("WORB_KAFKA_TOPIC", topic)
	if err := auth.InitDir(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	s := newWriteAuthServer(t)
	s.config.Port = 0
	s.producer, err = kafka.OpenFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	defer s.producer.Close()
	s.hook = filestream.NewHook(s.producer.Route(), s.producer.Publish)
	defer s.hook.Close()
	s.setupRoutes()
	if _, err := s.store.UpsertRun(store.UpsertRunParams{Entity: "1000000001", Project: "demo", Name: "train"}); err != nil {
		t.Fatal(err)
	}
	postConfigRequest(t, s, "/files/ignored/demo/train/file_stream", strings.NewReader(`{"files":{"output.log":{"content":["pending"]}}}`))

	child, err := os.FindProcess(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	defer child.Release()
	var signals atomic.Int32
	signalOnce := func(kmsg.Request) (kmsg.Response, error, bool) {
		cluster.DropControl()
		if err := child.Signal(syscall.SIGTERM); err != nil {
			t.Errorf("send SIGTERM: %v", err)
		} else {
			signals.Add(1)
		}
		return nil, nil, false
	}
	cluster.ControlKey(kmsg.NewPtrMetadataRequest().Key(), signalOnce)
	cluster.ControlKey(kmsg.NewPtrProduceRequest().Key(), signalOnce)
	if err := s.Run(); err != nil {
		t.Fatal(err)
	}
	if n := signals.Load(); n != 2 {
		t.Fatalf("sent %d signals, want one during the broker probe and one during delivery", n)
	}
	if got := s.producer.Stats(); got != (kafka.Stats{Delivered: 1}) {
		t.Fatalf("pending batch not flushed: %+v", got)
	}
}
