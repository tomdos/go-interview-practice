package main

import (
	"challenge8"
	"fmt"
	"slices"
	"sync"
	"time"
)

func serverStatus(server *challenge8.ChatServer) {
	lastClientNames := make([]string, 0)

	for true {
		currentClientNames := make([]string, 0)
		for _, c := range server.Clients {
			currentClientNames = append(currentClientNames, c.Name)
		}

		slices.Sort(currentClientNames)

		if !slices.Equal(lastClientNames, currentClientNames) {
			fmt.Printf("[Server] Users: %s\n", currentClientNames)
			lastClientNames = slices.Clone(currentClientNames)
		}

		time.Sleep(500 * time.Millisecond)
	}
}

func subClient(client *challenge8.Client) {
	for {
		msg := client.Receive()
		fmt.Printf("[%s] %s\n", client.Name, msg)
	}
}

func main() {
	server := challenge8.NewChatServer()

	var wg sync.WaitGroup
	wg.Add(1)
	go serverStatus(server)

	client1, _ := server.Connect("A")
	time.Sleep(1 * time.Second)
	client2, _ := server.Connect("B")
	time.Sleep(1 * time.Second)
	client3, _ := server.Connect("C")

	server.PrivateMessage(client1, "B", "private msg1")

	go subClient(client1)
	go subClient(client2)
	go subClient(client3)

	server.Broadcast(client1, "hey")
	time.Sleep(1 * time.Second)
	server.Broadcast(client2, "hello")

	wg.Wait()
}
