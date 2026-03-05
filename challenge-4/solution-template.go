package main

import (
	"fmt"
	"sync"
)

type Result struct {
	initialNode int
	nodes       []int
}

// ConcurrentBFSQueries concurrently processes BFS queries on the provided graph.
// - graph: adjacency list, e.g., graph[u] = []int{v1, v2, ...}
// - queries: a list of starting nodes for BFS.
// - numWorkers: how many goroutines can process BFS queries simultaneously.
//
// Return a map from the query (starting node) to the BFS order as a slice of nodes.
// YOU MUST use concurrency (goroutines + channels) to pass the performance tests.
func ConcurrentBFSQueries(graph map[int][]int, queries []int, numWorkers int) map[int][]int {
	// TODO: Implement concurrency-based BFS for multiple queries.
	// Return an empty map so the code compiles but fails tests if unchanged.

	if numWorkers == 0 || len(queries) == 0 {
		return map[int][]int{}
	}

	results := make(chan Result)
	finalResult := make(chan map[int][]int, 1)
	tasks := make(chan int)
	var wg sync.WaitGroup

	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			bfsPool(graph, tasks, results)
		}()
	}

	go resultConsumer(finalResult, results)

	for _, t := range queries {
		tasks <- t
	}
	close(tasks)
	wg.Wait()

	close(results)
	// use as sync wait
	r := <-finalResult
	close(finalResult)

	return r
}

func bfsPool(graph map[int][]int, tasks <-chan int, results chan<- Result) {
	for task := range tasks {
		results <- runBFS(graph, task)
	}
}

func runBFS(graph map[int][]int, initialNode int) Result {
	var nodes []int
	visitedNodes := make(map[int]bool)

	nodes = append(nodes, initialNode)
	visitedNodes[initialNode] = true

	for i := 0; i < len(nodes); i++ {
		for _, neighbor := range graph[nodes[i]] {
			if !visitedNodes[neighbor] {
				visitedNodes[neighbor] = true
				nodes = append(nodes, neighbor)
			}
		}
	}

	return Result{initialNode: initialNode, nodes: nodes}
}

func resultConsumer(finalResult chan<- map[int][]int, results <-chan Result) {
	r := make(map[int][]int)
	for result := range results {
		// fmt.Printf("Intial: %d nodes: %d\n", result.initialNode, result.nodes)
		r[result.initialNode] = result.nodes
	}

	finalResult <- r
}

func main() {
	graph := map[int][]int{
		// 0: {1, 2},
		// 1: {2, 3},
		// 2: {3},
		// 3: {4},
		// 4: {},
		0: {1, 2},
		1: {2, 3},
		2: {3},
		3: {4},
		4: {},
		5: {2},
	}
	queries := []int{1, 2, 3, 4, 5}
	numWorkers := 3

	results := ConcurrentBFSQueries(graph, queries, numWorkers)

	fmt.Printf("Final results %d\n", results)
	fmt.Println("-- reference -- ")
}
