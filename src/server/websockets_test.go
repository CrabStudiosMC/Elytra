package server

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
)

func TestWebsocketBagTryPushEnforcesConcurrentLimit(t *testing.T) {
	var bag WebsocketBag
	const limit = 3
	const attempts = 64
	var accepted atomic.Int64
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < attempts; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, cancel := context.WithCancel(context.Background())
			defer cancel()
			<-start
			if bag.TryPush(uuid.New(), &cancel, func() string { return "user" }, limit) {
				accepted.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()
	if accepted.Load() != limit || bag.Len() != limit {
		t.Fatalf("expected %d admitted connections, got %d with bag length %d", limit, accepted.Load(), bag.Len())
	}
	bag.CancelAll()
	if bag.Len() != 0 {
		t.Fatalf("expected cancellation to clear the bag, got %d connections", bag.Len())
	}
}

func TestWebsocketBagRemoveMakesCapacityAvailable(t *testing.T) {
	var bag WebsocketBag
	_, cancel := context.WithCancel(context.Background())
	defer cancel()
	first := uuid.New()
	if !bag.TryPush(first, &cancel, nil, 1) {
		t.Fatal("initial connection was rejected")
	}
	if bag.TryPush(uuid.New(), &cancel, nil, 1) {
		t.Fatal("connection was admitted above the limit")
	}
	bag.Remove(first)
	if !bag.TryPush(uuid.New(), &cancel, nil, 1) {
		t.Fatal("removed connection did not release its slot")
	}
	bag.CancelAll()
}

func TestWebsocketBagCancelUserUsesRefreshedIdentity(t *testing.T) {
	var bag WebsocketBag
	var refreshed atomic.Value
	refreshed.Store("first-user")
	first, cancelFirst := context.WithCancel(context.Background())
	defer cancelFirst()
	second, cancelSecond := context.WithCancel(context.Background())
	defer cancelSecond()
	legacy, cancelLegacy := context.WithCancel(context.Background())
	defer cancelLegacy()
	if !bag.TryPush(uuid.New(), &cancelFirst, func() string { return refreshed.Load().(string) }, 3) {
		t.Fatal("first connection was rejected")
	}
	if !bag.TryPush(uuid.New(), &cancelSecond, func() string { return "second-user" }, 3) {
		t.Fatal("second connection was rejected")
	}
	bag.Push(uuid.New(), &cancelLegacy)
	refreshed.Store("second-user")
	bag.CancelUser("first-user")
	if first.Err() != nil || second.Err() != nil || legacy.Err() != nil || bag.Len() != 3 {
		t.Fatal("revoking an old identity cancelled a refreshed or unrelated connection")
	}
	bag.CancelUser("second-user")
	if first.Err() != context.Canceled || second.Err() != context.Canceled {
		t.Fatal("revocation did not cancel every connection with the current identity")
	}
	if legacy.Err() != nil || bag.Len() != 1 {
		t.Fatal("revocation cancelled an unrelated connection or left cancelled entries")
	}
	bag.CancelAll()
	if legacy.Err() != context.Canceled || bag.Len() != 0 {
		t.Fatal("CancelAll did not cancel and remove the remaining connection")
	}
}
