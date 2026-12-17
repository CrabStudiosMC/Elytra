package events

import (
	"crypto/rand"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNewBus(t *testing.T) {
	bus := NewBus()
	defer bus.Destroy()
	listeners := []chan []byte{make(chan []byte, 1), make(chan []byte, 1)}
	for _, listener := range listeners {
		bus.On(listener)
	}

	topic, message := rand.Text(), rand.Text()
	bus.Publish(topic, message)
	for _, listener := range listeners {
		require.Len(t, listener, 1)
		require.Equal(t, Event{Topic: topic, Data: message}, MustDecode(<-listener))
		bus.Off(listener)
	}
}
