package broker

import (
	"context"
	"testing"
	"time"
)

func TestProcessingLeaseExpiryRedelivers(t *testing.T) {
	ctx := context.Background()
	for _, durable := range []bool{false, true} {
		name := "memory"
		var store Store = NewMemoryStore()
		if durable {
			name = "wal"
			wal, err := NewFileWALStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			store = wal
		}
		t.Run(name, func(t *testing.T) {
			defer store.Close()
			if err := store.DeclareQueue(ctx, QueueConfig{Name: "jobs"}); err != nil {
				t.Fatal(err)
			}
			if _, err := store.Append(ctx, Message{ID: "job-1", Payload: []byte("work")}, []Destination{{Kind: DestinationQueue, Name: "jobs"}}); err != nil {
				t.Fatal(err)
			}
			leased, err := store.Lease(ctx, LeaseRequest{Queue: "jobs", ConsumerID: "worker-1", Limit: 1, VisibilityTimeout: time.Second})
			if err != nil || len(leased) != 1 {
				t.Fatalf("lease: count=%d err=%v", len(leased), err)
			}
			initialLeaseUntil := leased[0].LeaseUntil
			if err := store.ExtendLease(ctx, LeaseRequest{MessageID: leased[0].ID, LeaseToken: leased[0].LeaseToken, ConsumerID: "worker-1", VisibilityTimeout: time.Minute}); err != nil {
				t.Fatalf("extend lease: %v", err)
			}
			processing := leased[0]
			processing.Status = MessageProcessing
			if err := store.Update(ctx, processing); err != nil {
				t.Fatalf("mark processing: %v", err)
			}
			stored, ok, err := store.Get(ctx, leased[0].ID)
			if err != nil || !ok || !stored.LeaseUntil.After(initialLeaseUntil) {
				t.Fatalf("processing update shortened extended lease: until=%s initial=%s err=%v", stored.LeaseUntil, initialLeaseUntil, err)
			}
			if n, err := store.SweepLeases(ctx, time.Now().Add(2*time.Minute)); err != nil || n != 1 {
				t.Fatalf("sweep processing lease: count=%d err=%v", n, err)
			}
			recovered, err := store.Lease(ctx, LeaseRequest{Queue: "jobs", ConsumerID: "worker-2", Limit: 1, VisibilityTimeout: time.Second})
			if err != nil || len(recovered) != 1 {
				t.Fatalf("redelivery: count=%d err=%v", len(recovered), err)
			}
			if recovered[0].ID != "job-1" || recovered[0].ConsumerID != "worker-2" {
				t.Fatalf("unexpected redelivery: %+v", recovered[0])
			}
		})
	}
}

func TestSubscriptionExtendsLeaseDuringLongHandler(t *testing.T) {
	ctx := context.Background()
	b, err := New(Config{DefaultVisibility: 60 * time.Millisecond, LeaseSweepInterval: 5 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer b.Stop(ctx)
	if err := b.DeclareQueue(ctx, QueueConfig{Name: "long-job", VisibilityTimeout: 60 * time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Publisher().Publish(ctx, "", "payload", WithQueue("long-job")); err != nil {
		t.Fatal(err)
	}
	leased, err := b.Store().Lease(ctx, LeaseRequest{Queue: "long-job", ConsumerID: "slow", Limit: 1, VisibilityTimeout: 60 * time.Millisecond})
	if err != nil || len(leased) != 1 {
		t.Fatalf("lease: count=%d err=%v", len(leased), err)
	}
	processing := leased[0]
	processing.Status = MessageProcessing
	if err := b.Store().Update(ctx, processing); err != nil {
		t.Fatal(err)
	}
	renewCtx, cancel := context.WithCancel(ctx)
	sub := &Subscription{b: b, cfg: ConsumerConfig{Name: "slow", Queue: "long-job", VisibilityTimeout: 60 * time.Millisecond}, ctx: renewCtx}
	sub.trackLease(leased[0])
	renewerDone := make(chan struct{})
	go func() {
		defer close(renewerDone)
		sub.leaseRenewalLoop()
	}()
	defer func() {
		cancel()
		<-renewerDone
	}()
	time.Sleep(180 * time.Millisecond)
	if n, err := b.Store().SweepLeases(ctx, time.Now()); err != nil || n != 0 {
		t.Fatalf("healthy handler lease expired: swept=%d err=%v", n, err)
	}
}
