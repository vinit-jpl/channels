/*
In below example, we will:

Create a buffered channel with a capacity of 3.
Launch 5 goroutines that represent tasks.
Use the channel to ensure that only 3 tasks can be in-progress at once.
*/
package main

import (
	"fmt"
	"time"
)

func worker(id int, ch chan int) {
	//pretend we are doing some work
	fmt.Printf("Worker %d started\n", id)

	time.Sleep(time.Second * 2)
	fmt.Printf("Worker %d finished\n", id)

	<-ch // signal we are done
}

func main() {

	// Create a buffered channel with  a capacity of 3

	bufferedChan := make(chan int, 3)

	// start 5 workers
	for i := 0; i <= 5; i++ {
		bufferedChan <- i // Fill the channel slot to represent a worker in-progress
		go worker(i, bufferedChan)
	}

	// Wait for all workers to finish
	// This is a simple way to wait; in real-world scenarios, you might use sync.WaitGroup or similar
	time.Sleep(7 * time.Second)
}
