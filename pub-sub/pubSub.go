package main

import (
	"fmt"
	"sync"
)

// PubSub is the main structure for our simple publish-subscribe system.

type PubSub struct {
	// mu is a RWMutex that allows multiple go routines to read from the subscribes map,
	// but only one go routine can write to it at a time.

	mu sync.RWMutex

	// subscribers is a map where the key is a topic (as a string) and the value is
	// a slice of channels. Each channel corresponds to a subscriber listening to that topic.

	/*
        {
			"topic1": [ch1, ch2, ch3],
			"topic2": [ch4, ch5]
		}
	*/
	subscribers map[string][]chan int
}

// NewPubSub creates a new PubSub instance and initializes its subscribers map.
func NewPubSub() *PubSub {
	return &PubSub{
		subscribers: make(map[string][]chan int),
	}
}

// Subscribe allows a subscriber to get updates for a specific topic.
// It returns a channel on which the subscriber will receive these updates.
func (ps *PubSub) Subscribe(topic string) <-chan int {
	// lock the map for writing
	ps.mu.Lock()
	defer ps.mu.Unlock()

	// create a new channel for the subscriber
	ch := make(chan int, 1) // buffered channel to prevent blocking

	// Append this subscriber's channel to the slice of channels for the given topic.
	ps.subscribers[topic] = append(ps.subscribers[topic], ch)

	return ch
}

// Publish sends the given value to all subscribers of a specific topic.
func (ps *PubSub) Publish(topic string, value int) {
	// lock the map for writing
	ps.mu.Lock()
	defer ps.mu.Unlock()

	// Iterate over all channels (subscribers) for this topic and send the value.
	for _, subscriber := range ps.subscribers[topic] {
		subscriber <- value
	}
}

// Close removes a specific subscriber from a topic and closes its channel.
func (ps *PubSub) Close(topic string, subCh <-chan int) {
	// Lock the map for writing.
	ps.mu.Lock()
	defer ps.mu.Unlock()

	// Find the subscriber's channel in the slice for the given topic.
	subscribers, found := ps.subscribers[topic]
	if !found {
		return
	}

	for i, subscriber := range subscribers {
		if subscriber == subCh {
			// Close the channel.
			close(subscriber)

			// Remove this channel from the slice.
			ps.subscribers[topic] = append(subscribers[:i], subscribers[i+1:]...)
			break
		}
	}
}

func main() {
	// Create a new pub-sub instance.
	ps := NewPubSub()

	// A subscriber subscribes to "topic1".
	subscriber := ps.Subscribe("topic1")

	// A publisher publishes the value 42 to "topic1".
	go func() {
		ps.Publish("topic1", 42)
	}()

	// The subscriber receives the value.
	value := <-subscriber
	fmt.Println("Received value:", value) // Expected: Received value: 42

	// Close the subscriber's channel and remove it from the topic's subscribers.
	ps.Close("topic1", subscriber)
}
