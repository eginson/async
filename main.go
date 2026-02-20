package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

func main() {

	ch := make(chan (int), 5)

	task3(ch)

	total := 0
LOOP:
	for {
		select {
		case i, ok := <-ch:

			if !ok {

				break LOOP
			}

			total += i

		default:

			break LOOP

		}

	}

	//fmt.Println(total)

	task8()

}

func task1() {

	wg := &sync.WaitGroup{}

	wg.Add(1)

	go func() {

		defer wg.Done()

		fmt.Println("Hello from gourutine")

	}()

	wg.Wait()

}

func task2() {

	wg := &sync.WaitGroup{}

	for i := 1; i < 6; i++ {

		wg.Add(1)

		go func() {

			defer wg.Done()

			fmt.Println(i)

		}()
	}

	wg.Wait()

}

func task3(ch chan (int)) {

	wg := &sync.WaitGroup{}

	for i := 1; i < 6; i++ {

		wg.Add(1)

		go addNum(i, ch, wg)

	}

	wg.Wait()

	close(ch)

}

func addNum(num int, ch chan (int), wg *sync.WaitGroup) {

	defer wg.Done()

	ch <- num

}

func task4() {

	mu := &sync.Mutex{}

	wg := &sync.WaitGroup{}

	count := 0

	for i := 0; i < 10; i++ {

		wg.Add(1)

		go func(mu *sync.Mutex) {

			defer wg.Done()

			mu.Lock()

			count++

			mu.Unlock()

		}(mu)

	}

	wg.Wait()

	fmt.Println(count)

}

func task5() {

	var count int32

	wg := &sync.WaitGroup{}

	for i := 0; i < 10; i++ {

		wg.Add(1)

		go func() {

			defer wg.Done()

			atomic.AddInt32(&count, 1)

		}()

	}

	wg.Wait()

	fmt.Println(count)

}

func task6() {

	input := make(chan int)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	go StartBatchProcessor(ctx, input)

	go func() {
		for i := 1; i <= 20; i++ {
			input <- i
			time.Sleep(300 * time.Millisecond)
		}
	}()

	<-ctx.Done()
	fmt.Println("Main: processing stopped")
}

func StartBatchProcessor(ctx context.Context, input <-chan int) {

	batch := 0

LOOP:
	for {

		select {
		case _, ok := <-input:

			if !ok {
				fmt.Println("Processed batch:", batch)
				break LOOP
			}

			batch++
			if batch == 5 {
				fmt.Println("Processed batch:", batch)
				batch = 0
			}
		case <-ctx.Done():
			fmt.Println("Processed batch:", batch)
			break LOOP
		}

	}

}

func task8() {

	resultMap := FetchURLs([]string{"https://vk.com/", "https://telegram.org"})

	fmt.Println(resultMap)

}

func worker(resultMap map[string]string, ctx context.Context, wg *sync.WaitGroup, mu *sync.Mutex,
	jobs <-chan (string), client *http.Client, cancel context.CancelFunc) {

	defer wg.Done()

	for {

		select {
		case <-ctx.Done():
			return
		case url := <-jobs:
			resp, err := client.Get(url)

			if err != nil {

				fmt.Printf("request error %s", err.Error())

				cancel()

				return
			}

			if err != nil {

				fmt.Printf("response error %s", err.Error())

				cancel()

				return
			}

			body, err := io.ReadAll(resp.Body)

			resp.Body.Close()

			if err != nil {

				fmt.Printf("response read error %s", err.Error())

				cancel()

				return

			}

			result := strconv.Itoa(resp.StatusCode) + string(body)

			mu.Lock()

			resultMap[url] = result[:100]

			mu.Unlock()
		}

	}

}

func FetchURLs(urls []string) map[string]string {

	resultMap := make(map[string]string)

	ctx, cancel := context.WithCancel(context.Background())

	wg := &sync.WaitGroup{}

	mu := &sync.Mutex{}

	const numWorkers = 10

	urlCount := len(urls)

	jobs := make(chan string, urlCount)

	client := &http.Client{
		Timeout: 5 * time.Second,
	}

	for w := 1; w <= numWorkers; w++ {

		wg.Add(1)

		go worker(resultMap, ctx, wg, mu, jobs, client, cancel)
	}

	for _, url := range urls {

		jobs <- url

	}

	close(jobs)

	wg.Wait()

	cancel()

	return resultMap

}
