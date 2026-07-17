package main

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

const (
	totalTransacciones = 50
	totalWorkers       = 5
)

func productor(transacciones_entrantes chan<- int) {
	for i := 1; i <= totalTransacciones; i++ {
		transacciones_entrantes <- i
	}
	close(transacciones_entrantes)
}

func worker(id int, transacciones_entrantes <-chan int, registro_contable chan<- string, wg *sync.WaitGroup) {
	defer wg.Done()
	for tx := range transacciones_entrantes {
		delay := time.Duration(100+rand.Intn(301)) * time.Millisecond
		time.Sleep(delay)
		registro_contable <- fmt.Sprintf("Transacción %d aprobada por el Nodo %d", tx, id)
	}
}

func main() {
	transacciones_entrantes := make(chan int)
	registro_contable := make(chan string)

	var wg sync.WaitGroup

	go productor(transacciones_entrantes)

	for i := 1; i <= totalWorkers; i++ {
		wg.Add(1)
		go worker(i, transacciones_entrantes, registro_contable, &wg)
	}

	go func() {
		wg.Wait()
		close(registro_contable)
	}()

	contador := 0
	for resultado := range registro_contable {
		contador++
		fmt.Printf("[%d/%d] %s\n", contador, totalTransacciones, resultado)
	}

	fmt.Printf("\nProceso finalizado. Se procesaron %d transacciones con %d nodos.\n", contador, totalWorkers)
}
