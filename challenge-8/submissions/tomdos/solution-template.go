// Package challenge8 contains the solution for Challenge 8: Chat Server with Channels.
package challenge8

import (
	"errors"
	"fmt"
	"sync"
	// Add any other necessary imports
)

// Client represents a connected chat client
type Client struct {
	Name      string
	MsgIn     chan string
	connected bool

	// TODO: Implement this struct
	// Hint: username, message channel, mutex, disconnected flag
}

// Send sends a message to the client
func (c *Client) Send(message string) {
	if !c.connected {
		return
	}

	c.MsgIn <- message
}

// Receive returns the next message for the client (blocking)
func (c *Client) Receive() string {
	msg := <-c.MsgIn
	return msg
}

// ChatServer manages client connections and message routing
type ChatServer struct {
	Clients   map[string]*Client
	ClientsMu sync.Mutex
}

// NewChatServer creates a new chat server instance
func NewChatServer() *ChatServer {
	// TODO: Implement this function
	server := &ChatServer{Clients: make(map[string]*Client)}
	return server
}

// Connect adds a new client to the chat server
func (s *ChatServer) Connect(username string) (*Client, error) {
	s.ClientsMu.Lock()
	defer s.ClientsMu.Unlock()

	if s.Clients[username] != nil {
		return nil, ErrUsernameAlreadyTaken
	}

	c := &Client{Name: username, MsgIn: make(chan string, ClientMsgBuffer), connected: true}
	s.Clients[username] = c

	return c, nil
}

// Disconnect removes a client from the chat server
func (s *ChatServer) Disconnect(client *Client) {
	s.ClientsMu.Lock()
	defer s.ClientsMu.Unlock()

	if s.Clients[client.Name] != nil {
		client.connected = false
		close(client.MsgIn)
		delete(s.Clients, client.Name)
	}
}

// Broadcast sends a message to all connected clients
func (s *ChatServer) Broadcast(sender *Client, message string) {
	s.ClientsMu.Lock()
	defer s.ClientsMu.Unlock()

	msg := fmt.Sprintf("%s: %s", sender.Name, message)
	for _, client := range s.Clients {
		if client.Name == sender.Name {
			continue
		}

		client.Send(msg)
	}
}

// PrivateMessage sends a message to a specific client
func (s *ChatServer) PrivateMessage(sender *Client, recipient string, message string) error {
	// TODO: Implement this method
	// Hint: find recipient, check errors, send message
	s.ClientsMu.Lock()
	defer s.ClientsMu.Unlock()

	if !sender.connected {
		return ErrClientDisconnected
	}

	if s.Clients[recipient] == nil {
		return ErrRecipientNotFound
	}

	msg := fmt.Sprintf("%s: %s", sender.Name, message)
	s.Clients[recipient].Send(msg)

	return nil
}

// Common errors that can be returned by the Chat Server
var (
	ErrUsernameAlreadyTaken = errors.New("username already taken")
	ErrRecipientNotFound    = errors.New("recipient not found")
	ErrClientDisconnected   = errors.New("client disconnected")
	// Add more error types as needed
)

var ClientMsgBuffer = 10
